"""Durable RabbitMQ primitives for asynchronous seckill order creation."""

import json
from typing import Any

import pika
from pika.exceptions import AMQPError

from app.core.config import get_settings

settings = get_settings()
ORDER_EXCHANGE = "seckill.orders"
ORDER_ROUTING_KEY = "seckill.order"
ORDER_QUEUE = "seckill.order.queue"
RETRY_EXCHANGE = "seckill.orders.retry"
RETRY_ROUTING_KEY = "seckill.order.retry"
RETRY_QUEUE = "seckill.order.retry.queue"
DLX_EXCHANGE = "seckill.orders.dlx"
DLX_ROUTING_KEY = "seckill.order.failed"
DLQ = "seckill.order.dlq"


class MessagePublishError(RuntimeError):
    """The outbox retains the reservation until delivery is confirmed."""


def connection_parameters() -> pika.URLParameters:
    parameters = pika.URLParameters(settings.rabbitmq_url)
    parameters.heartbeat = 30
    parameters.blocked_connection_timeout = 5
    parameters.socket_timeout = 5
    parameters.stack_timeout = 10
    return parameters


def declare_topology(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.exchange_declare(exchange=ORDER_EXCHANGE, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=RETRY_EXCHANGE, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=DLX_EXCHANGE, exchange_type="direct", durable=True)
    channel.queue_declare(
        queue=ORDER_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": RETRY_EXCHANGE,
            "x-dead-letter-routing-key": RETRY_ROUTING_KEY,
        },
    )
    channel.queue_bind(queue=ORDER_QUEUE, exchange=ORDER_EXCHANGE, routing_key=ORDER_ROUTING_KEY)
    channel.queue_declare(
        queue=RETRY_QUEUE,
        durable=True,
        arguments={
            "x-message-ttl": settings.seckill_retry_delay_seconds * 1000,
            "x-dead-letter-exchange": ORDER_EXCHANGE,
            "x-dead-letter-routing-key": ORDER_ROUTING_KEY,
        },
    )
    channel.queue_bind(queue=RETRY_QUEUE, exchange=RETRY_EXCHANGE, routing_key=RETRY_ROUTING_KEY)
    channel.queue_declare(queue=DLQ, durable=True)
    channel.queue_bind(queue=DLQ, exchange=DLX_EXCHANGE, routing_key=DLX_ROUTING_KEY)


def _properties() -> pika.BasicProperties:
    return pika.BasicProperties(content_type="application/json", delivery_mode=pika.DeliveryMode.Persistent)


def publish_seckill_order(order: dict[str, int]) -> None:
    """Publish only after Redis has reserved stock; publisher confirms prevent silent loss."""
    connection = None
    try:
        connection = pika.BlockingConnection(connection_parameters())
        channel = connection.channel()
        declare_topology(channel)
        channel.confirm_delivery()
        published = channel.basic_publish(
            exchange=ORDER_EXCHANGE,
            routing_key=ORDER_ROUTING_KEY,
            body=json.dumps(order, separators=(",", ":")),
            properties=_properties(),
            mandatory=True,
        )
        if published is False:
            raise MessagePublishError("RabbitMQ 未确认秒杀订单消息")
    except (AMQPError, OSError, ValueError) as error:
        raise MessagePublishError("秒杀订单消息投递失败") from error
    finally:
        if connection and connection.is_open:
            connection.close()


def publish_dead_letter(
    channel: pika.adapters.blocking_connection.BlockingChannel, body: bytes, headers: dict[str, Any] | None
) -> None:
    channel.basic_publish(
        exchange=DLX_EXCHANGE,
        routing_key=DLX_ROUTING_KEY,
        body=body,
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            headers=headers or {},
        ),
        mandatory=True,
    )


def rabbitmq_is_available() -> bool:
    connection = None
    try:
        connection = pika.BlockingConnection(connection_parameters())
        channel = connection.channel()
        declare_topology(channel)
        return True
    except (AMQPError, OSError, ValueError):
        return False
    finally:
        if connection and connection.is_open:
            connection.close()
