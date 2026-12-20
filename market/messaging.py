import logging
import os
from collections.abc import Callable
from contextlib import asynccontextmanager, closing
from threading import Event, Thread

import pika
from fastapi import FastAPI
from pydantic import ValidationError

from market.database import Database

logger = logging.getLogger("uvicorn.error")
Handler = Callable[[Database, bytes], None]


def publish_batch(channel, database: Database, queue: str):
    rows = database.pending()
    for row in rows:
        channel.basic_publish(
            exchange="",
            routing_key=queue,
            body=row["payload"].encode(),
            mandatory=True,
            properties=pika.BasicProperties(
                message_id=row["order_id"],
                delivery_mode=2,
                content_type="application/json",
            ),
        )
        database.mark_sent(row["order_id"])
    return len(rows)


def process(channel, tag: int, database: Database, handler: Handler, body: bytes):
    try:
        handler(database, body)
    except ValidationError:
        logger.exception("Некорректное событие отправлено в очередь ошибок")
        channel.basic_reject(tag, requeue=False)
    else:
        channel.basic_ack(tag)


def worker(url: str, queue: str, stop: Event, run: Callable):
    params = pika.URLParameters(url)
    params.blocked_connection_timeout = 10
    params.socket_timeout = 3
    while not stop.is_set():
        try:
            with closing(pika.BlockingConnection(params)) as connection:
                channel = connection.channel()
                channel.queue_declare(queue=queue + ".invalid", durable=True)
                channel.queue_declare(
                    queue=queue,
                    durable=True,
                    arguments={
                        "x-queue-type": "classic",
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": queue + ".invalid",
                    },
                )
                run(channel)
        except pika.exceptions.AMQPConnectionError:
            logger.warning("Нет связи с RabbitMQ для %s, повтор через 2 секунды", queue)
            stop.wait(2)
        except Exception:
            logger.exception("Сбой обработки %s, повтор через 2 секунды", queue)
            stop.wait(2)


def create_service(
    name: str, prefix: str, schema: str, outgoing: str, incoming: str, handler: Handler
):
    database = Database(os.getenv("DB_PATH", f"{name.lower()}.sqlite"))

    @asynccontextmanager
    async def lifespan(app):
        database.initialize(schema)
        url = os.environ["BROKER_URL"]
        stop = Event()

        def publish(channel):
            channel.confirm_delivery()
            while not stop.is_set():
                if not publish_batch(channel, database, outgoing):
                    channel.connection.process_data_events(time_limit=0.2)

        def consume(channel):
            channel.basic_qos(prefetch_count=1)
            for method, _, body in channel.consume(incoming, inactivity_timeout=0.5):
                if stop.is_set():
                    break
                if method is not None:
                    process(channel, method.delivery_tag, database, handler, body)

        threads = [
            Thread(target=worker, args=(url, queue, stop, run), daemon=True)
            for queue, run in [(outgoing, publish), (incoming, consume)]
        ]
        for thread in threads:
            thread.start()
        try:
            yield
        finally:
            stop.set()
            for thread in threads:
                thread.join(timeout=3)

    app = FastAPI(
        title=f"ВышМаркет | {name}",
        docs_url=prefix + "/docs",
        openapi_url=prefix + "/openapi.json",
        redoc_url=None,
        lifespan=lifespan,
    )

    @app.get("/health", include_in_schema=False)
    def health():
        with database.transaction() as db:
            db.execute("SELECT 1 FROM outbox LIMIT 1")
        return {"status": "ok"}

    return app, database
