import json
import os
import time
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = os.getenv("MARKET_URL", "http://127.0.0.1:8080")
USER = uuid4().hex


def api(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(
        f"{BASE}/{path}?user_id={USER}",
        data=data,
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def create(amount):
    order = api("orders", {"amount": amount, "description": "Блокнот"})
    assert order["status"] == "NEW"
    return order["id"]


def wait_for(key, expected):
    for _ in range(150):
        status = api(f"orders/{key}")["status"]
        if status != "NEW":
            assert status == expected, status
            print(key, status)
            return
        time.sleep(0.2)
    raise TimeoutError(f"Заказ {key} остался в статусе NEW")


def main():
    print("user_id", USER)
    wait_for(create(1), "CANCELLED")
    api("accounts", {})
    api("accounts/top-up", {"amount": "100.00"})
    wait_for(create("30.25"), "FINISHED")
    wait_for(create(70), "CANCELLED")
    assert len(api("orders")) == 3
    assert api("accounts")["balance"] == "69.75"
    print("Баланс 69.75, все проверки пройдены")


if __name__ == "__main__":
    main()
