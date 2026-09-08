"""RabbitMQ worker for seckill orders. Run with ``python -m app.worker``."""

import json
import logging
import time
from typing import Any
from threading import Event, Thread

import pika
from pika.exceptions import AMQPError
from sqlalchemy import select

from app.api.auth import redis_client
from app.core.seckill import dispatch_outbox, finish_order, status_key
from app.core.config import get_settings
from app.core.messaging import (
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


def compensate_failed_payload(payload: dict[str, Any] | None) -> None:
    """Serialize terminal failure with consumers, and never release a committed order."""
    if not payload:
        return
    with SessionLocal() as db:
        db.scalar(select(SeckillVoucher).where(
            SeckillVoucher.voucher_id == int(payload["voucherId"])
        ).with_for_update())
        order = db.get(VoucherOrder, int(payload["orderId"]))
        if order is not None:
            finish_order(payload, "SUCCEEDED")
        else:
            finish_order(payload, "FAILED", "订单处理失败，请重新领取")


def create_order(payload: dict[str, int]) -> str:
    """Serialize stock mutations; redelivery repairs status after a committed order."""
    order_id, user_id, voucher_id = (int(payload[key]) for key in ("orderId", "userId", "voucherId"))
    with SessionLocal() as db:
        seckill = db.scalar(select(SeckillVoucher).where(
            SeckillVoucher.voucher_id == voucher_id
        ).with_for_update())
        existing = db.get(VoucherOrder, order_id)
        if existing is not None:
            if existing.user_id != user_id or existing.voucher_id != voucher_id:
                raise ValueError("Order identity mismatch")
            finish_order(payload, "SUCCEEDED")
            return "done"
        state = redis_client.hgetall(status_key(order_id))
        # New messages must match an accepted reservation. Old queues must be
        # drained before upgrading; unknown or terminal messages cannot buy stock.
        if (state.get("state") != "PENDING" or state.get("userId") != str(user_id)
                or state.get("voucherId") != str(voucher_id)):
            return "rejected"
        duplicate = db.scalar(select(VoucherOrder.id).where(
            VoucherOrder.user_id == user_id, VoucherOrder.voucher_id == voucher_id
        ))
        if duplicate or seckill is None or seckill.stock <= 0:
            finish_order(payload, "FAILED", "已领取或库存不足")
            return "rejected"
        seckill.stock -= 1
        db.add(VoucherOrder(id=order_id, user_id=user_id, voucher_id=voucher_id, pay_type=1, status=1))
        db.commit()
        finish_order(payload, "SUCCEEDED")
        return "done"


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
            try:
                compensate_failed_payload(payload)
            except Exception:
                logger.exception("Terminal status unavailable; retaining delivery for retry")
                channel.basic_nack(method.delivery_tag, requeue=True)
                return
            publish_dead_letter(channel, body, properties.headers)
            channel.basic_ack(method.delivery_tag)
        else:
            logger.exception("Seckill message failed; sending to retry queue (attempt=%s)", attempts + 1)
            channel.basic_nack(method.delivery_tag, requeue=False)


def run() -> None:
    """Reconnect forever; Docker/Kubernetes restarts remain a second safety net."""
    stop = Event()

    def dispatch_forever() -> None:
        while not stop.is_set():
            try:
                dispatch_outbox()
            except Exception:
                logger.exception("Outbox dispatch failed; accepted reservations retained")
            stop.wait(1)

    Thread(target=dispatch_forever, name="seckill-outbox", daemon=True).start()
    while True:
        connection = None
        try:
            connection = pika.BlockingConnection(connection_parameters())
            channel = connection.channel()
            declare_topology(channel)
            channel.confirm_delivery()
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
