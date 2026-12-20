from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from market import orders, payments
from market.contracts import REQUESTS, PaymentRequest
from market.database import Database
from market.messaging import process, publish_batch


def service(module, path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(path))
    database = Database(str(path))
    database.initialize(module.SCHEMA)
    return TestClient(module.build_app()), database


@pytest.fixture
def shop(tmp_path, monkeypatch):
    return service(orders, tmp_path / "orders.sqlite", monkeypatch)


@pytest.fixture
def bank(tmp_path, monkeypatch):
    return service(payments, tmp_path / "payments.sqlite", monkeypatch)


def request(cents):
    event = PaymentRequest(order_id=uuid4(), user_id="a", cents=cents)
    return event.model_dump_json().encode()


def deposit(client, amount):
    response = client.post("/accounts/top-up?user_id=a", json={"amount": amount})
    assert response.status_code == 200
    return response.json()["balance"]


def order(client):
    response = client.post(
        "/orders?user_id=a", json={"amount": "4.90", "description": "Кофе"}
    )
    assert response.status_code == 202
    assert response.json()["status"] == "NEW"
    return response.json()["id"]


def test_single_account(bank):
    client, _ = bank
    assert client.get("/accounts?user_id=a").status_code == 404
    assert (
        client.post("/accounts/top-up?user_id=a", json={"amount": 1}).status_code == 404
    )
    assert client.post("/accounts?user_id=a").status_code == 201
    assert deposit(client, "0.10") == "0.10"
    assert client.post("/accounts?user_id=a").status_code == 409
    assert deposit(client, "0.20") == "0.30"


@pytest.mark.parametrize("value", [0, -1, "NaN", "1.001", "10000000000", True])
def test_bad_amount(bank, shop, value):
    assert (
        bank[0].post("/accounts/top-up?user_id=a", json={"amount": value}).status_code
        == 422
    )
    assert (
        shop[0]
        .post("/orders?user_id=a", json={"amount": value, "description": "x"})
        .status_code
        == 422
    )
    assert not shop[1].pending()


def test_input_and_visibility(shop, bank):
    client, _ = shop
    assert bank[0].post("/accounts").status_code == 422
    assert client.get("/orders?user_id=%20").status_code == 422
    assert (
        client.post(
            "/orders?user_id=a", json={"amount": 5, "description": "  "}
        ).status_code
        == 422
    )
    key = order(client)
    assert client.get("/orders?user_id=b").json() == []
    assert client.get(f"/orders/{key}?user_id=b").status_code == 404
    assert client.get("/orders?user_id=a").json()[0]["id"] == key


@pytest.mark.parametrize(
    ("funds", "status", "balance"),
    [
        (None, "CANCELLED", "10.00"),
        (4, "CANCELLED", "14.00"),
        ("4.90", "FINISHED", "10.00"),
    ],
)
def test_flow_with_duplicates(shop, bank, funds, status, balance):
    client, db = shop
    accounts, ledger = bank
    if funds is not None:
        accounts.post("/accounts?user_id=a")
        deposit(accounts, funds)
    key = order(client)
    body = db.pending()[0]["payload"].encode()
    payments.pay(ledger, body)
    if funds is None:
        accounts.post("/accounts?user_id=a")
    deposit(accounts, 10)
    payments.pay(ledger, body)
    assert accounts.get("/accounts?user_id=a").json()["balance"] == balance
    (result,) = ledger.pending()
    for _ in range(2):
        orders.apply_result(db, result["payload"].encode())
    assert client.get(f"/orders/{key}?user_id=a").json()["status"] == status


def fail(*args):
    raise RuntimeError("interrupted")


def test_atomic_order(shop, monkeypatch):
    client, db = shop
    monkeypatch.setattr(orders, "enqueue", fail)
    with pytest.raises(RuntimeError):
        order(client)
    assert not db.pending()
    assert client.get("/orders?user_id=a").json() == []


def test_rollback_before_ack(bank, monkeypatch):
    client, db = bank
    client.post("/accounts?user_id=a")
    deposit(client, 10)
    body = request(500)
    channel = Mock()
    with monkeypatch.context() as patch:
        patch.setattr(payments, "enqueue", fail)
        with pytest.raises(RuntimeError):
            process(channel, 1, db, payments.pay, body)
    channel.basic_ack.assert_not_called()
    assert not db.pending()
    assert client.get("/accounts?user_id=a").json()["balance"] == "10.00"
    process(channel, 2, db, payments.pay, body)
    channel.basic_ack.assert_called_once_with(2)
    assert client.get("/accounts?user_id=a").json()["balance"] == "5.00"


def test_publish_retry(shop):
    client, db = shop
    key = order(client)
    channel = Mock()
    channel.basic_publish.side_effect = [ConnectionError(), None]
    with pytest.raises(ConnectionError):
        publish_batch(channel, db, REQUESTS)
    assert db.pending()[0]["order_id"] == key
    assert publish_batch(channel, db, REQUESTS) == 1
    assert not db.pending()
    assert channel.basic_publish.call_args.kwargs["properties"].message_id == key


def test_invalid_message(bank):
    channel = Mock()
    process(channel, 3, bank[1], payments.pay, b"{}")
    channel.basic_reject.assert_called_once_with(3, requeue=False)
    channel.basic_ack.assert_not_called()


def test_concurrent_operations(bank):
    client, db = bank
    client.post("/accounts?user_id=a")
    deposit(client, 100)
    repeat = request(100)
    with ThreadPoolExecutor(max_workers=10) as pool:
        tasks = []
        for _ in range(12):
            tasks.extend(
                [
                    pool.submit(deposit, client, 1),
                    pool.submit(payments.pay, db, repeat),
                    pool.submit(payments.pay, db, request(200)),
                ]
            )
        for task in tasks:
            task.result()
    assert len(db.pending()) == 13
    assert client.get("/accounts?user_id=a").json()["balance"] == "87.00"


def test_no_overdraft(bank):
    client, db = bank
    client.post("/accounts?user_id=a")
    deposit(client, 5)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda _: payments.pay(db, request(500)), range(10)))
    assert sum("FINISHED" in row["payload"] for row in db.pending()) == 1
    assert client.get("/accounts?user_id=a").json()["balance"] == "0.00"
