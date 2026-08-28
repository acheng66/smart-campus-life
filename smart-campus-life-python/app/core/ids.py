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
            current_ms = int(time.time() * 1000)
            if current_ms == self._last_ms:
                self._sequence = (self._sequence + 1) & 0xFFF
                while self._sequence == 0:
                    current_ms = int(time.time() * 1000)
            else:
                self._sequence = 0
            self._last_ms = current_ms
            return ((current_ms - self._epoch_ms) << 22) | (self._node_id << 12) | self._sequence
