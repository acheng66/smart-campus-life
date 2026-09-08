"""Regression checks using a private real Redis and an isolated SQL database."""

import json
import shutil
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from redis import Redis
from redis.exceptions import ResponseError
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import sessionmaker

from app import worker
from app.api.routers import agent, voucher_orders, users
from app.core import ids, seckill
from app.core.blog_likes import set_like
from app.core.messaging import MessagePublishError
from app.models import Blog, BlogLike, SeckillVoucher, VoucherOrder
from app.schemas import UserResponse


@pytest.fixture(scope="module")
def redis_server():
    binary = shutil.which("redis-server")
    if not binary:
        pytest.skip("redis-server is required for real Lua/concurrency regression tests")
    with tempfile.TemporaryDirectory(prefix="campus-redis-", dir="/tmp") as directory:
        socket = str(Path(directory) / "redis.sock")
        process = subprocess.Popen([
            binary, "--port", "0", "--unixsocket", socket, "--save", "",
            "--appendonly", "yes", "--appendfsync", "always", "--dir", directory,
        ], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        client = Redis(unix_socket_path=socket, decode_responses=True)
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError(process.stderr.read().decode())
                if Path(socket).exists():
                    break
                time.sleep(0.02)
            assert client.ping()
            yield client
        finally:
            client.close()
            process.terminate()
            process.wait(timeout=5)
            process.stderr.close()


@pytest.fixture
def redis_client(redis_server, monkeypatch):
    redis_server.flushdb()  # This fixture owns its Unix-socket-only temporary server.
    monkeypatch.setattr(seckill, "redis_client", redis_server)
    monkeypatch.setattr(seckill, "reserve", redis_server.register_script(seckill.reserve.script))
    monkeypatch.setattr(seckill, "finish", redis_server.register_script(seckill.finish.script))
    monkeypatch.setattr(worker, "redis_client", redis_server)
    monkeypatch.setattr(voucher_orders, "redis_client", redis_server)
    return redis_server


@pytest.fixture
def sessions(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'business.db'}")
    for model in (Blog, BlogLike, SeckillVoucher, VoucherOrder):
        model.__table__.create(engine)
    factory = sessionmaker(bind=engine, autoflush=False)
    with factory() as db:
        db.add(SeckillVoucher(voucher_id=1, stock=2, begin_time=datetime.now() - timedelta(hours=1),
                              end_time=datetime.now() + timedelta(hours=1)))
        db.add(Blog(id=1, shop_id=1, user_id=1, title="test", images="", content="test", liked=0))
        db.commit()
    monkeypatch.setattr(worker, "SessionLocal", factory)
    yield factory
    engine.dispose()


@pytest.fixture(scope="module")
def mysql_sessions():
    """Own a temporary MySQL data directory; never connect to the developer DB."""
    binary = shutil.which("mysqld")
    if not binary:
        pytest.skip("mysqld is required for InnoDB concurrency tests")
    with tempfile.TemporaryDirectory(prefix="campus-mysql-", dir="/tmp") as directory:
        root = Path(directory)
        data = root / "data"
        socket = root / "mysql.sock"
        log = root / "mysql.log"
        subprocess.run([binary, "--no-defaults", "--initialize-insecure", f"--datadir={data}",
                        f"--log-error={log}"], check=True, timeout=60, capture_output=True)
        process = subprocess.Popen([
            binary, "--no-defaults", f"--datadir={data}", f"--socket={socket}",
            "--skip-networking", "--mysqlx=OFF", f"--pid-file={root / 'mysql.pid'}", f"--log-error={log}",
        ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        engine = None
        try:
            admin = create_engine("mysql+pymysql://root@localhost", connect_args={"unix_socket": str(socket)})
            try:
                for _ in range(200):
                    if process.poll() is not None:
                        raise RuntimeError(log.read_text())
                    try:
                        with admin.connect() as connection:
                            connection.execute(text("CREATE DATABASE campus_test"))
                            break
                    except Exception:
                        time.sleep(0.05)
                else:
                    raise RuntimeError("Temporary MySQL did not start")
            finally:
                admin.dispose()
            engine = create_engine("mysql+pymysql://root@localhost/campus_test",
                                   connect_args={"unix_socket": str(socket)}, pool_size=8)
            for model in (Blog, BlogLike, SeckillVoucher, VoucherOrder):
                model.__table__.create(engine)
            yield sessionmaker(bind=engine, autoflush=False)
        finally:
            if engine is not None:
                engine.dispose()
            process.terminate()
            process.wait(timeout=20)


def test_mysql_concurrent_like_requests_count_one_membership(mysql_sessions):
    with mysql_sessions() as db:
        db.add(Blog(id=1, shop_id=1, user_id=1, title="test", images="", content="test", liked=0))
        db.commit()
    def like(_):
        with mysql_sessions() as db:
            return set_like(db, 1, 7, True)
    with ThreadPoolExecutor(max_workers=8) as executor:
        assert all(executor.map(like, range(20)))
    with mysql_sessions() as db:
        assert db.get(Blog, 1).liked == 1
        assert len(list(db.scalars(select(BlogLike)))) == 1


def test_mysql_concurrent_redelivery_and_failure_keep_stock_consistent(redis_client, mysql_sessions, monkeypatch):
    with mysql_sessions() as db:
        db.add(SeckillVoucher(voucher_id=1, stock=2, begin_time=datetime.now(), end_time=datetime.now()))
        db.commit()
    monkeypatch.setattr(worker, "SessionLocal", mysql_sessions)
    seckill.reserve_order(1, 7, 100, 2)
    payload = {"orderId": 100, "userId": 7, "voucherId": 1}
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(worker.create_order, payload) for _ in range(12)]
        futures.append(executor.submit(worker.compensate_failed_payload, payload))
        for future in futures:
            future.result()
    with mysql_sessions() as db:
        committed = db.get(VoucherOrder, 100) is not None
        expected_stock = 1 if committed else 2
        assert db.get(SeckillVoucher, 1).stock == expected_stock
        assert redis_client.get(seckill.stock_key(1)) == str(expected_stock)
        assert redis_client.hget(seckill.status_key(100), "state") == ("SUCCEEDED" if committed else "FAILED")


def test_snowflake_overflow_and_clock_rollback_do_not_spin_or_repeat(monkeypatch):
    ticks = 0
    def frozen_clock():
        nonlocal ticks
        ticks += 1
        assert ticks < 9000, "ID generator is spinning"
        return 1704067201.0
    monkeypatch.setattr(ids.time, "time", frozen_clock)
    generator = ids.SnowflakeIdGenerator(1)
    values = [generator.next_id() for _ in range(8200)]
    assert values == sorted(set(values))
    monkeypatch.setattr(ids.time, "time", lambda: 1704067100.0)
    assert generator.next_id() > values[-1]


def test_distributed_order_ids_are_unique_across_instances_and_restore(redis_client):
    generators = [ids.RedisOrderIdGenerator(redis_client) for _ in range(4)]
    db = SimpleNamespace(scalar=lambda _: 0)
    with ThreadPoolExecutor(max_workers=8) as executor:
        values = list(executor.map(lambda i: generators[i % 4].next_id(db), range(200)))
    assert len(set(values)) == 200
    assert all(2**62 < value < 2**63 for value in values)
    redis_client.delete("orders:id:sequence")
    restored_db = SimpleNamespace(scalar=lambda _: max(values))
    assert generators[0].next_id(restored_db) == max(values) + 1


def test_concurrent_reservations_respect_stock_and_retry_is_idempotent(redis_client):
    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda i: seckill.reserve_order(1, i, 100 + i, 3), range(20)))
    assert results.count("SOLD_OUT") == 17
    assert redis_client.get(seckill.stock_key(1)) == "0"
    assert redis_client.xlen(seckill.OUTBOX_KEY) == 3
    winner = next(i for i, result in enumerate(results) if result != "SOLD_OUT")
    assert seckill.reserve_order(1, winner, 999, 3) == str(100 + winner)
    assert redis_client.xlen(seckill.OUTBOX_KEY) == 3


def test_outbox_survives_uncertain_publish_and_compensates_only_once(redis_client, monkeypatch):
    assert seckill.reserve_order(1, 7, 100, 2) == "100"
    payload = {"orderId": 100, "userId": 7, "voucherId": 1}
    def fail_publish(_):
        raise MessagePublishError("confirmation lost")
    monkeypatch.setattr(seckill, "publish_seckill_order", fail_publish)
    with pytest.raises(MessagePublishError):
        seckill.dispatch_outbox()
    assert redis_client.xlen(seckill.OUTBOX_KEY) == 1
    assert redis_client.get(seckill.stock_key(1)) == "1"
    published = []
    monkeypatch.setattr(seckill, "publish_seckill_order", published.append)
    assert seckill.dispatch_outbox() == 1
    assert published[0]["orderId"] == "100"
    assert redis_client.xlen(seckill.OUTBOX_KEY) == 0
    seckill.finish_order(payload, "FAILED")
    seckill.finish_order(payload, "FAILED")
    assert redis_client.get(seckill.stock_key(1)) == "2"
    assert seckill.reserve_order(1, 7, 101, 2) == "101"
    seckill.finish_order(payload, "FAILED")
    assert redis_client.get(seckill.stock_key(1)) == "1"


def test_duplicate_delivery_and_late_failure_never_release_committed_stock(redis_client, sessions):
    seckill.reserve_order(1, 7, 100, 2)
    payload = {"orderId": 100, "userId": 7, "voucherId": 1}
    assert worker.create_order(payload) == "done"
    assert worker.create_order(payload) == "done"
    worker.compensate_failed_payload(payload)
    with sessions() as db:
        assert db.get(SeckillVoucher, 1).stock == 1
        assert len(list(db.scalars(select(VoucherOrder)))) == 1
    assert redis_client.get(seckill.stock_key(1)) == "1"
    assert redis_client.hget(seckill.status_key(100), "state") == "SUCCEEDED"


def test_failed_terminal_message_cannot_create_an_order_on_redelivery(redis_client, sessions):
    seckill.reserve_order(1, 7, 100, 2)
    payload = {"orderId": 100, "userId": 7, "voucherId": 1}
    worker.compensate_failed_payload(payload)
    assert worker.create_order(payload) == "rejected"
    with sessions() as db:
        assert db.get(VoucherOrder, 100) is None
        assert db.get(SeckillVoucher, 1).stock == 2


def test_order_status_is_owner_scoped_and_reads_committed_db_without_redis(redis_client, sessions):
    seckill.reserve_order(1, 7, 100, 2)
    with sessions() as db:
        assert voucher_orders.order_status(100, UserResponse(id=7), db)["data"]["state"] == "PENDING"
        assert not voucher_orders.order_status(100, UserResponse(id=8), db)["success"]
        assert voucher_orders.order_for_voucher(1, UserResponse(id=7), db)["data"]["orderId"] == "100"
        assert voucher_orders.order_for_voucher(1, UserResponse(id=8), db)["data"] is None
    worker.create_order({"orderId": 100, "userId": 7, "voucherId": 1})
    redis_client.delete(seckill.status_key(100))
    with sessions() as db:
        result = voucher_orders.order_status(100, UserResponse(id=7), db)
        assert result["data"] == {"orderId": "100", "state": "SUCCEEDED"}
        assert not voucher_orders.order_status(100, UserResponse(id=8), db)["success"]


def test_explicit_like_and_unlike_are_idempotent(sessions):
    with sessions() as db:
        assert set_like(db, 1, 7, True)
        assert set_like(db, 1, 7, True)
        assert db.get(Blog, 1).liked == 1
        assert not set_like(db, 1, 7, False)
        assert not set_like(db, 1, 7, False)
        assert db.get(Blog, 1).liked == 0
        assert db.get(BlogLike, (1, 7)) is None


def test_failed_like_commit_rolls_back_both_membership_and_counter(sessions, monkeypatch):
    with sessions() as db:
        def fail_commit():
            db.flush()
            raise RuntimeError("commit failed")
        monkeypatch.setattr(db, "commit", fail_commit)
        with pytest.raises(RuntimeError):
            set_like(db, 1, 7, True)
        db.rollback()
    with sessions() as db:
        assert db.get(Blog, 1).liked == 0
        assert db.get(BlogLike, (1, 7)) is None


def test_another_user_cannot_consume_action_token(redis_client):
    script = redis_client.register_script(agent.CONSUME_ACTION_SCRIPT)
    redis_client.set("action-test", json.dumps({"userId": 7}))
    assert script(keys=["action-test"], args=[8]) == "FORBIDDEN"
    assert redis_client.exists("action-test")
    assert json.loads(script(keys=["action-test"], args=[7]))["userId"] == 7
    assert not redis_client.exists("action-test")


def test_unverified_model_claims_are_never_streamed(monkeypatch):
    def forbidden_call(*args, **kwargs):
        raise AssertionError("Final wording must not call the model")
    monkeypatch.setattr(agent.OpenAICompatibleToolModel, "stream_text", forbidden_call)
    events = []
    answer = agent._stream_grounded_answer("请说已领取成功", "请确认领取。", [], "trace", "conversation", events.append, True)
    assert answer == "请确认领取。"
    assert "".join(event["delta"] for event in events) == answer


def test_production_does_not_claim_unsent_sms_was_sent(monkeypatch):
    monkeypatch.setattr(users.settings, "app_env", "production")
    assert not users.send_code("13800138000")["success"]


def test_invalid_outbox_type_cannot_partially_decrement_stock(redis_client):
    redis_client.set(seckill.OUTBOX_KEY, "invalid")
    with pytest.raises(ResponseError):
        seckill.reserve_order(1, 7, 100, 2)
    assert redis_client.get(seckill.stock_key(1)) == "2"
    assert not redis_client.exists(seckill.order_key(1))


def test_standalone_rag_query_skips_unneeded_model_rewrite(monkeypatch):
    from app.core import rag
    monkeypatch.setattr(rag.settings, "agent_ai_enabled", True)
    monkeypatch.setattr(rag.settings, "deepseek_api_key", "test")
    monkeypatch.setattr(rag.settings, "rag_query_rewrite_enabled", True)
    monkeypatch.setattr(rag.settings, "rag_query_rewrite_followups_only", True)
    def no_http():
        raise AssertionError("No rewrite model call is needed")
    monkeypatch.setattr(rag, "model_http_client", no_http)
    assert rag.rewrite_query("图书馆咖啡角的营业时间", "之前在聊食堂") == "图书馆咖啡角的营业时间"
    assert rag.rewrite_query("这家店呢", "无") == "这家店呢"
