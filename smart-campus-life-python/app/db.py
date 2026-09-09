"""MySQL 数据库连接、SQLAlchemy Session 和审计时间字段的统一管理。"""

from collections.abc import Generator
from datetime import datetime

from sqlalchemy import create_engine, event
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from app.core.config import get_settings


class Base(DeclarativeBase):
    pass


@event.listens_for(Base, "before_insert", propagate=True)
def populate_audit_timestamps(_: object, __: object, target: object) -> None:
    """Match the Java schema's non-null create/update timestamp contract."""
    now = datetime.now()
    if hasattr(target, "create_time") and getattr(target, "create_time") is None:
        setattr(target, "create_time", now)
    if hasattr(target, "update_time") and getattr(target, "update_time") is None:
        setattr(target, "update_time", now)


@event.listens_for(Base, "before_update", propagate=True)
def refresh_update_timestamp(_: object, __: object, target: object) -> None:
    if hasattr(target, "update_time"):
        setattr(target, "update_time", datetime.now())


settings = get_settings()
engine = create_engine(settings.database_url, echo=settings.sql_echo, pool_pre_ping=True)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)


def get_db() -> Generator[Session, None, None]:
    """Yield one database session per request without altering the existing schema."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
