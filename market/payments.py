from fastapi import HTTPException

from market.contracts import (
    REQUESTS,
    RESULTS,
    Account,
    Amount,
    PaymentRequest,
    PaymentResult,
    User,
    rubles,
)
from market.database import Database, enqueue
from market.messaging import create_service

SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
    user_id TEXT PRIMARY KEY,
    balance INTEGER NOT NULL DEFAULT 0 CHECK(typeof(balance) = 'integer' AND balance >= 0)
);
CREATE TABLE IF NOT EXISTS inbox (
    order_id TEXT PRIMARY KEY,
    payload TEXT NOT NULL
);
"""


def pay(database: Database, body: bytes):
    request = PaymentRequest.model_validate_json(body)
    with database.transaction() as db:
        inserted = db.execute(
            "INSERT INTO inbox VALUES (?, ?) ON CONFLICT(order_id) DO NOTHING",
            (str(request.order_id), request.model_dump_json()),
        )
        if not inserted.rowcount:
            return

        debit = db.execute(
            """UPDATE accounts SET balance = balance - ?
               WHERE user_id = ? AND balance >= ?""",
            (request.cents, request.user_id, request.cents),
        )
        status = "FINISHED" if debit.rowcount else "CANCELLED"
        enqueue(db, PaymentResult(order_id=request.order_id, status=status))


def build_app():
    app, database = create_service(
        "Payments", "/accounts", SCHEMA, RESULTS, REQUESTS, pay
    )

    @app.post("/accounts", status_code=201, summary="Открыть счет")
    def create_account(user_id: User) -> Account:
        with database.transaction() as db:
            created = db.execute(
                "INSERT INTO accounts(user_id) VALUES (?) ON CONFLICT(user_id) DO NOTHING",
                (user_id,),
            )
            if not created.rowcount:
                raise HTTPException(409, "Счет уже существует")
        return Account(user_id=user_id, balance=rubles(0))

    @app.post("/accounts/top-up", summary="Пополнить счет")
    def top_up(user_id: User, data: Amount) -> Account:
        with database.transaction() as db:
            row = db.execute(
                """UPDATE accounts SET balance = balance + ?
                   WHERE user_id = ? AND balance <= ? RETURNING balance""",
                (data.cents, user_id, 2**63 - 1 - data.cents),
            ).fetchone()
            if row is None:
                if db.execute(
                    "SELECT 1 FROM accounts WHERE user_id = ?", (user_id,)
                ).fetchone():
                    raise HTTPException(409, "Превышен лимит счета")
                raise HTTPException(404, "Счет не найден")
        return Account(user_id=user_id, balance=rubles(row["balance"]))

    @app.get("/accounts", summary="Узнать баланс")
    def balance(user_id: User) -> Account:
        with database.transaction() as db:
            row = db.execute(
                "SELECT balance FROM accounts WHERE user_id = ?", (user_id,)
            ).fetchone()
        if row is None:
            raise HTTPException(404, "Счет не найден")
        return Account(user_id=user_id, balance=rubles(row["balance"]))

    return app


app = build_app()
