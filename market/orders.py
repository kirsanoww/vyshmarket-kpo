from uuid import UUID, uuid4

from fastapi import HTTPException

from market.contracts import (
    REQUESTS,
    RESULTS,
    NewOrder,
    Order,
    PaymentRequest,
    PaymentResult,
    User,
    rubles,
)
from market.database import Database, enqueue
from market.messaging import create_service

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    cents INTEGER NOT NULL CHECK(cents > 0),
    description TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'NEW' CHECK(status IN ('NEW','FINISHED','CANCELLED'))
);
CREATE INDEX IF NOT EXISTS by_user ON orders(user_id);
"""


def apply_result(database: Database, body: bytes):
    result = PaymentResult.model_validate_json(body)
    with database.transaction() as db:
        db.execute(
            "UPDATE orders SET status = ? WHERE id = ? AND status = 'NEW'",
            (result.status, str(result.order_id)),
        )


def as_order(row) -> Order:
    return Order(**dict(row), amount=rubles(row["cents"]))


def build_app():
    app, database = create_service(
        "Orders", "/orders", SCHEMA, REQUESTS, RESULTS, apply_result
    )

    @app.post("/orders", status_code=202, summary="Создать заказ и запустить оплату")
    def create_order(user_id: User, data: NewOrder) -> Order:
        order_id = uuid4()
        with database.transaction() as db:
            row = db.execute(
                """INSERT INTO orders(id, user_id, cents, description)
                   VALUES (?, ?, ?, ?) RETURNING *""",
                (str(order_id), user_id, data.cents, data.description),
            ).fetchone()
            enqueue(
                db, PaymentRequest(order_id=order_id, user_id=user_id, cents=data.cents)
            )
        return as_order(row)

    @app.get("/orders", summary="Список заказов пользователя")
    def list_orders(user_id: User) -> list[Order]:
        with database.transaction() as db:
            rows = db.execute(
                "SELECT * FROM orders WHERE user_id = ? ORDER BY rowid DESC", (user_id,)
            ).fetchall()
        return [as_order(row) for row in rows]

    @app.get("/orders/{order_id}", summary="Заказ и статус оплаты")
    def get_order(user_id: User, order_id: UUID) -> Order:
        with database.transaction() as db:
            row = db.execute(
                "SELECT * FROM orders WHERE id = ? AND user_id = ?",
                (str(order_id), user_id),
            ).fetchone()
        if row is None:
            raise HTTPException(404, "Заказ не найден")
        return as_order(row)

    return app


app = build_app()
