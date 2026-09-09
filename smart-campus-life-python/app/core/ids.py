"""订单 ID 生成：提供单机 Snowflake 和 Redis 共享序列两种实现。"""

import threading
import time


class SnowflakeIdGenerator:
    """Small, dependency-free 64-bit ID generator for ``tb_voucher_order``."""

    _epoch_ms = 1_704_067_200_000  # 2024-01-01 UTC

    def __init__(self, node_id: int) -> None:
        if not 0 <= node_id < 1024:
            raise ValueError("WORKER_NODE_ID must be between 0 and 1023")
        self._node_id = node_id
        self._last_ms = -1
        self._sequence = 0
        self._lock = threading.Lock()

    def next_id(self) -> int:
        with self._lock:
            # Keep a logical clock during wall-clock rollback. Sequence overflow
            # advances it by one millisecond instead of spinning indefinitely.
            current_ms = max(int(time.time() * 1000), self._last_ms)
            if current_ms == self._last_ms:
                self._sequence = (self._sequence + 1) & 0xFFF
                if self._sequence == 0:
                    current_ms += 1
            else:
                self._sequence = 0
            self._last_ms = current_ms
            return ((current_ms - self._epoch_ms) << 22) | (self._node_id << 12) | self._sequence


class RedisOrderIdGenerator:
    """Share one persistent sequence across API processes and restarts.

    Lua returns a decimal string to avoid rounding 64-bit IDs in Redis's double
    precision number representation. Reserve the upper half of BIGINT for these
    IDs so they do not collide with existing Snowflake orders.
    """

    def __init__(self, redis_client) -> None:
        self._redis = redis_client
        self._next = redis_client.register_script("""
if redis.call('exists', KEYS[1]) == 0 then
  if ARGV[1] == '' then return redis.error_reply('Order sequence disappeared; retry') end
  redis.call('set', KEYS[1], ARGV[1])
end
redis.call('incr', KEYS[1])
return redis.call('get', KEYS[1])
""")

    def next_id(self, db) -> int:
        seed = ""
        if not self._redis.exists('orders:id:sequence'):
            # Recover above committed IDs after a Redis restore/reset. Pending
            # reservations and the counter must be backed up together.
            from sqlalchemy import func, select
            from app.models import VoucherOrder
            seed = str(max(1 << 62, db.scalar(select(func.max(VoucherOrder.id))) or 0))
        return int(self._next(keys=['orders:id:sequence'], args=[seed]))
