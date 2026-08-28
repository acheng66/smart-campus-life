"""RabbitMQ worker for seckill orders. Run with ``python -m app.worker``."""

import json
import logging
import time
from typing import Any

import pika
from pika.exceptions import AMQPError
from redis.exceptions import RedisError
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from app.api.auth import redis_client
from app.api.routers.voucher_orders import compensate_seckill, seckill_order_key, seckill_stock_key
from app.core.config import get_settings
from app.core.messaging import (
    DLX_EXCHANGE,
    DLX_ROUTING_KEY,
    ORDER_QUEUE,
    RETRY_QUEUE,
    connection_parameters,
    declare_topology,
    publish_dead_letter,
)
from app.db import SessionLocal
from app.models import SeckillVoucher, VoucherOrder

logger = logging.getLogger("smart-campus-life.seckill-worker")
settings = get_settings()


def retry_count(headers: dict[str, Any] | None) -> int:
    """Count completed trips through the delay queue from RabbitMQ x-death headers."""
    return sum(
        int(death.get("count", 0))
        for death in (headers or {}).get("x-death", [])
        if death.get("queue") == RETRY_QUEUE
    )


def compensate_reservation(voucher_id: int, user_id: int) -> None:
    compensate_seckill(
        keys=[seckill_stock_key(voucher_id), seckill_order_key(voucher_id)], args=[str(user_id)]
    )


def compensate_failed_payload(payload: dict[str, Any] | None) -> None:
    """Release the Redis reservation when an order can never be persisted."""
    if not payload:
        return
    try:
        compensate_reservation(int(payload["voucherId"]), int(payload["userId"]))
    except (KeyError, TypeError, ValueError, RedisError):
        logger.exception("Unable to compensate failed seckill reservation")


def create_order(payload: dict[str, int]) -> str:
    """Return ``done`` for idempotency or ``rejected`` for a permanent stock conflict."""
    order_id = int(payload["orderId"])
    user_id = int(payload["userId"])
    voucher_id = int(payload["voucherId"])
    db = SessionLocal()
    try:
        if db.get(VoucherOrder, order_id) is not None:
            return "done"
        # A prior manual/legacy order can exist even when this message has a new snowflake ID.
        if db.scalar(
            select(VoucherOrder.id).where(
                VoucherOrder.user_id == user_id, VoucherOrder.voucher_id == voucher_id
            )
        ):
            compensate_reservation(voucher_id, user_id)
            return "rejected"
        updated = db.execute(
            update(SeckillVoucher)
            .where(SeckillVoucher.voucher_id == voucher_id, SeckillVoucher.stock > 0)
            .values(stock=SeckillVoucher.stock - 1)
        )
        if updated.rowcount != 1:
            db.rollback()
            compensate_reservation(voucher_id, user_id)
            return "rejected"
        db.add(VoucherOrder(id=order_id, user_id=user_id, voucher_id=voucher_id, pay_type=1, status=1))
        db.commit()
        return "done"
    except IntegrityError:
        db.rollback()
        # The unique (user_id, voucher_id) index makes duplicate deliveries safe.
        if db.scalar(
            select(VoucherOrder.id).where(
                VoucherOrder.user_id == user_id, VoucherOrder.voucher_id == voucher_id
            )
        ):
            compensate_reservation(voucher_id, user_id)
            return "rejected"
        raise
    finally:
        db.close()


def handle_delivery(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    method: pika.spec.Basic.Deliver,
    properties: pika.BasicProperties,
    body: bytes,
) -> None:
    payload: dict[str, Any] | None = None
    try:
        payload = json.loads(body)
        outcome = create_order(payload)
        logger.info("seckill_order_id=%s outcome=%s", payload.get("orderId"), outcome)
        channel.basic_ack(method.delivery_tag)
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        logger.exception("Malformed seckill message moved to dead-letter queue")
        publish_dead_letter(channel, body, properties.headers)
        channel.basic_ack(method.delivery_tag)
    except Exception:
        attempts = retry_count(properties.headers)
        if attempts >= settings.seckill_max_retries:
            logger.exception("Seckill message exhausted retries and moved to dead-letter queue")
            compensate_failed_payload(payload)
            publish_dead_letter(channel, body, properties.headers)
            channel.basic_ack(method.delivery_tag)
        else:
            logger.exception("Seckill message failed; sending to retry queue (attempt=%s)", attempts + 1)
            channel.basic_nack(method.delivery_tag, requeue=False)


def run() -> None:
    """Reconnect forever; Docker/Kubernetes restarts remain a second safety net."""
    while True:
        connection = None
        try:
            connection = pika.BlockingConnection(connection_parameters())
            channel = connection.channel()
            declare_topology(channel)
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=ORDER_QUEUE, on_message_callback=handle_delivery, auto_ack=False)
            logger.info("Seckill worker is consuming queue=%s", ORDER_QUEUE)
            channel.start_consuming()
        except (AMQPError, OSError, ValueError):
            logger.exception("Seckill worker connection failed; retrying in 5 seconds")
            time.sleep(5)
        finally:
            if connection and connection.is_open:
                connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
