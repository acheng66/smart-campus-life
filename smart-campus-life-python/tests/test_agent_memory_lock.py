"""测试 Agent 摘要分布式锁的续期、失锁和安全释放行为。"""

from __future__ import annotations

import time

import pytest

from app.core.agent_memory import SummaryLockLease


class FakeRedis:
    def __init__(self, value: str) -> None:
        self.value = value
        self.renew_calls = 0
        self.closed = False

    def eval(self, script: str, _keys: int, _key: str, token: str, *args: object) -> int:
        if "pexpire" in script:
            self.renew_calls += 1
            return 1 if self.value == token else 0
        if "del" in script and self.value == token:
            self.value = ""
            return 1
        return 0

    def close(self) -> None:
        self.closed = True


def _wait_until(predicate, timeout: float = 0.3) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


def test_summary_lock_watchdog_renews_and_releases_its_own_token() -> None:
    token = "worker-a"
    redis = FakeRedis(token)
    lease = SummaryLockLease(redis, "summary-lock", token, 100, 0.01).start_watchdog()

    assert _wait_until(lambda: redis.renew_calls >= 2)
    lease.renew_or_raise()
    lease.release()

    assert redis.value == ""
    assert redis.closed is True


def test_summary_lock_watchdog_detects_lost_ownership_without_deleting_new_lock() -> None:
    redis = FakeRedis("worker-a")
    lease = SummaryLockLease(redis, "summary-lock", "worker-a", 100, 0.01).start_watchdog()
    redis.value = "worker-b"

    assert _wait_until(lambda: lease.lost)
    with pytest.raises(RuntimeError, match="其他 Worker"):
        lease.renew_or_raise()
    lease.release()

    assert redis.value == "worker-b"
    assert redis.closed is True
