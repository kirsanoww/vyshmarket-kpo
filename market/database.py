import sqlite3
from contextlib import closing, contextmanager

from market.contracts import PaymentRequest, PaymentResult

OUTBOX = """
CREATE TABLE IF NOT EXISTS outbox (
    order_id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    sent INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS pending ON outbox(sent) WHERE sent = 0;
"""


class Database:
    def __init__(self, path: str):
        self.path = path

    @contextmanager
    def transaction(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.row_factory = sqlite3.Row
            with db:
                yield db

    def initialize(self, schema: str):
        with self.transaction() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(OUTBOX + schema)

    def pending(self):
        with self.transaction() as db:
            return db.execute(
                "SELECT order_id, payload FROM outbox WHERE sent = 0 ORDER BY rowid LIMIT 50"
            ).fetchall()

    def mark_sent(self, order_id: str):
        with self.transaction() as db:
            db.execute("UPDATE outbox SET sent = 1 WHERE order_id = ?", (order_id,))


def enqueue(db: sqlite3.Connection, event: PaymentRequest | PaymentResult):
    db.execute(
        "INSERT INTO outbox(order_id, payload) VALUES (?, ?)",
        (str(event.order_id), event.model_dump_json()),
    )
