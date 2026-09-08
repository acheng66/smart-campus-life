"""Atomic Redis reservations and an AOF-backed outbox for RabbitMQ delivery."""

import json

from app.api.auth import redis_client
from app.core.messaging import publish_seckill_order

OUTBOX_KEY = "seckill:outbox"
STATUS_TTL = 7 * 24 * 60 * 60


def stock_key(voucher_id: int) -> str:
    return f"seckill:stock:{voucher_id}"


def order_key(voucher_id: int) -> str:
    return f"seckill:order:{voucher_id}"


def status_key(order_id: int) -> str:
    return f"seckill:status:{order_id}"


reserve = redis_client.register_script("""
-- Lua scripts are atomic but runtime errors do not roll back earlier writes.
-- Validate key types before touching stock or the outbox.
local expected = {'string', 'set', 'hash', 'hash', 'stream'}
for i = 1, #KEYS do
  local kind = redis.call('type', KEYS[i]).ok
  if kind ~= 'none' and kind ~= expected[i] then
    return redis.error_reply('Invalid reservation key type')
  end
end
local existing = redis.call('hget', KEYS[3], ARGV[1])
if existing then return existing end
if redis.call('sismember', KEYS[2], ARGV[1]) == 1 then return 'DUPLICATE' end
local stock = redis.call('get', KEYS[1])
if not stock or tonumber(stock) <= 0 then return 'SOLD_OUT' end
redis.call('decr', KEYS[1])
redis.call('sadd', KEYS[2], ARGV[1])
redis.call('hset', KEYS[3], ARGV[1], ARGV[2])
redis.call('hset', KEYS[4], 'userId', ARGV[1], 'voucherId', ARGV[4], 'state', 'PENDING')
redis.call('xadd', KEYS[5], '*', 'payload', ARGV[3])
return ARGV[2]
""")

# A late duplicate failure cannot release another request's reservation.
finish = redis_client.register_script("""
if redis.call('hget', KEYS[1], 'state') ~= 'PENDING' then return 0 end
if redis.call('hget', KEYS[1], 'userId') ~= ARGV[3] then return 0 end
if redis.call('hget', KEYS[1], 'voucherId') ~= ARGV[6] then return 0 end
redis.call('hset', KEYS[1], 'state', ARGV[1], 'error', ARGV[2])
redis.call('expire', KEYS[1], ARGV[5])
if ARGV[1] == 'FAILED' and redis.call('hget', KEYS[4], ARGV[3]) == ARGV[4] then
  redis.call('hdel', KEYS[4], ARGV[3])
  if redis.call('srem', KEYS[3], ARGV[3]) == 1 then
    if redis.call('exists', KEYS[2]) == 1 then redis.call('incr', KEYS[2]) end
  end
end
return 1
""")


def reserve_order(voucher_id: int, user_id: int, order_id: int, stock: int) -> str:
    redis_client.set(stock_key(voucher_id), max(stock, 0), nx=True)
    # IDs stay strings in JSON too: JavaScript and Lua cannot represent BIGINT exactly.
    payload = {"orderId": str(order_id), "userId": str(user_id), "voucherId": str(voucher_id)}
    return str(reserve(
        keys=[stock_key(voucher_id), order_key(voucher_id), f"seckill:requests:{voucher_id}",
              status_key(order_id), OUTBOX_KEY],
        args=[str(user_id), str(order_id), json.dumps(payload), str(voucher_id)],
    ))


def finish_order(payload: dict, state: str, error: str = "") -> None:
    if state not in {"SUCCEEDED", "FAILED"}:
        raise ValueError("Invalid terminal order state")
    voucher_id, user_id, order_id = (int(payload[key]) for key in ("voucherId", "userId", "orderId"))
    finish(
        keys=[status_key(order_id), stock_key(voucher_id), order_key(voucher_id),
              f"seckill:requests:{voucher_id}"],
        args=[state, error, str(user_id), str(order_id), STATUS_TTL, str(voucher_id)],
    )


def dispatch_outbox(limit: int = 100) -> int:
    """Delete only after publisher confirmation; uncertain delivery is retried.

    Multiple dispatchers may publish the same entry. The DB order ID and unique
    user/voucher constraint make those duplicate deliveries harmless.
    """
    sent = 0
    for entry_id, fields in redis_client.xrange(OUTBOX_KEY, count=limit):
        publish_seckill_order(json.loads(fields["payload"]))
        redis_client.xdel(OUTBOX_KEY, entry_id)
        sent += 1
    return sent
