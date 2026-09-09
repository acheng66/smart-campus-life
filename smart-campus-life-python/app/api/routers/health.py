"""服务健康检查接口：区分进程存活与依赖服务就绪。"""

from fastapi import APIRouter, HTTPException
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.api.auth import redis_client
from app.api.result import ok
from app.core.messaging import rabbitmq_is_available
from app.db import SessionLocal

router = APIRouter(tags=["system"])


@router.get("/health")
def healthcheck() -> dict:
    return ok({"status": "ok", "service": "smart-campus-life-python"})


def _dependency_status() -> dict[str, str]:
    """Check required backing services without exposing connection details."""
    status: dict[str, str] = {}
    try:
        with SessionLocal() as db:
            db.execute(text("SELECT 1"))
        status["database"] = "ok"
    except SQLAlchemyError:
        status["database"] = "unavailable"

    try:
        redis_client.ping()
        status["redis"] = "ok"
    except RedisError:
        status["redis"] = "unavailable"

    status["rabbitmq"] = "ok" if rabbitmq_is_available() else "unavailable"
    return status


@router.get("/health/ready")
def readiness() -> dict:
    """Report whether MySQL and Redis are reachable for business requests."""
    dependencies = _dependency_status()
    if "unavailable" in dependencies.values():
        raise HTTPException(status_code=503, detail="依赖服务暂不可用")
    return ok({"status": "ready", "service": "smart-campus-life-python", "dependencies": dependencies})
