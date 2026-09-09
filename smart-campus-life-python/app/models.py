"""SQLAlchemy 数据模型：把 MySQL 业务表映射为 Python 类。"""

from datetime import date, datetime

from sqlalchemy import BigInteger, DateTime, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class Shop(Base):
    """Existing ``tb_shop`` record; this mapping deliberately creates no tables."""

    __tablename__ = "tb_shop"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    name: Mapped[str] = mapped_column(String(128))
    type_id: Mapped[int] = mapped_column("type_id", BigInteger)
    images: Mapped[str | None] = mapped_column(String(2048))
    area: Mapped[str | None] = mapped_column(String(128))
    address: Mapped[str | None] = mapped_column(String(255))
    x: Mapped[float | None] = mapped_column()
    y: Mapped[float | None] = mapped_column()
    avg_price: Mapped[int | None] = mapped_column("avg_price", BigInteger)
    sold: Mapped[int | None] = mapped_column(Integer)
    comments: Mapped[int | None] = mapped_column(Integer)
    score: Mapped[int | None] = mapped_column(Integer)
    open_hours: Mapped[str | None] = mapped_column("open_hours", String(128))
    owner_id: Mapped[int | None] = mapped_column("owner_id", BigInteger)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class Voucher(Base):
    __tablename__ = "tb_voucher"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    shop_id: Mapped[int] = mapped_column("shop_id", BigInteger)
    title: Mapped[str] = mapped_column(String(128))
    sub_title: Mapped[str | None] = mapped_column("sub_title", String(255))
    rules: Mapped[str | None] = mapped_column(Text)
    pay_value: Mapped[int | None] = mapped_column("pay_value", BigInteger)
    actual_value: Mapped[int | None] = mapped_column("actual_value", BigInteger)
    type: Mapped[int | None] = mapped_column(Integer)
    status: Mapped[int | None] = mapped_column(Integer)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class SeckillVoucher(Base):
    __tablename__ = "tb_seckill_voucher"

    voucher_id: Mapped[int] = mapped_column("voucher_id", BigInteger, primary_key=True)
    stock: Mapped[int] = mapped_column(Integer)
    begin_time: Mapped[datetime] = mapped_column("begin_time", DateTime)
    end_time: Mapped[datetime] = mapped_column("end_time", DateTime)


class User(Base):
    __tablename__ = "tb_user"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    phone: Mapped[str] = mapped_column(String(11), unique=True)
    password: Mapped[str | None] = mapped_column(String(128))
    nick_name: Mapped[str | None] = mapped_column("nick_name", String(32))
    icon: Mapped[str | None] = mapped_column(String(255))
    # The Java V1 migration adds this column to the active database schema.
    role: Mapped[int] = mapped_column(Integer, default=0)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class Blog(Base):
    __tablename__ = "tb_blog"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    shop_id: Mapped[int] = mapped_column("shop_id", BigInteger)
    user_id: Mapped[int] = mapped_column("user_id", BigInteger)
    title: Mapped[str] = mapped_column(String(255))
    images: Mapped[str] = mapped_column(String(2048))
    content: Mapped[str] = mapped_column(Text)
    liked: Mapped[int | None] = mapped_column(Integer)
    comments: Mapped[int | None] = mapped_column(Integer)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class BlogComment(Base):
    """Existing community comment record stored in ``tb_blog_comments``."""

    __tablename__ = "tb_blog_comments"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_id: Mapped[int] = mapped_column("user_id", BigInteger)
    blog_id: Mapped[int] = mapped_column("blog_id", BigInteger)
    parent_id: Mapped[int] = mapped_column("parent_id", BigInteger)
    answer_id: Mapped[int] = mapped_column("answer_id", BigInteger)
    content: Mapped[str] = mapped_column(String(255))
    liked: Mapped[int | None] = mapped_column(Integer)
    # 0 normal, 1 reported, 2 hidden. The original SQL uses a tinyint column.
    status: Mapped[int | None] = mapped_column(Integer)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class BlogLike(Base):
    __tablename__ = "tb_blog_like"

    blog_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    create_time: Mapped[datetime | None] = mapped_column(DateTime)


class Follow(Base):
    __tablename__ = "tb_follow"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_id: Mapped[int] = mapped_column("user_id", BigInteger)
    follow_user_id: Mapped[int] = mapped_column("follow_user_id", BigInteger)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)


class VoucherOrder(Base):
    __tablename__ = "tb_voucher_order"
    __table_args__ = (UniqueConstraint("user_id", "voucher_id", name="uk_user_voucher"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_id: Mapped[int] = mapped_column("user_id", BigInteger)
    voucher_id: Mapped[int] = mapped_column("voucher_id", BigInteger)
    pay_type: Mapped[int] = mapped_column("pay_type", Integer, default=1)
    status: Mapped[int] = mapped_column(Integer, default=1)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    pay_time: Mapped[datetime | None] = mapped_column("pay_time", DateTime)
    use_time: Mapped[datetime | None] = mapped_column("use_time", DateTime)
    refund_time: Mapped[datetime | None] = mapped_column("refund_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class ShopType(Base):
    __tablename__ = "tb_shop_type"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    name: Mapped[str | None] = mapped_column(String(32))
    icon: Mapped[str | None] = mapped_column(String(255))
    sort: Mapped[int | None] = mapped_column(Integer)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class UserInfo(Base):
    __tablename__ = "tb_user_info"

    user_id: Mapped[int] = mapped_column("user_id", BigInteger, primary_key=True)
    city: Mapped[str | None] = mapped_column(String(64))
    introduce: Mapped[str | None] = mapped_column(String(128))
    fans: Mapped[int | None] = mapped_column(Integer)
    followee: Mapped[int | None] = mapped_column(Integer)
    gender: Mapped[bool | None] = mapped_column()
    birthday: Mapped[date | None] = mapped_column()
    credits: Mapped[int | None] = mapped_column(Integer)
    level: Mapped[bool | None] = mapped_column()
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class ShopKnowledgeDocument(Base):
    __tablename__ = "tb_shop_knowledge_document"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    shop_id: Mapped[int] = mapped_column("shop_id", BigInteger)
    uploader_id: Mapped[int] = mapped_column("uploader_id", BigInteger)
    title: Mapped[str] = mapped_column(String(200))
    # Business metadata travels with every chunk into pgvector / Elasticsearch.
    # It is deliberately kept on the document, rather than copied into MySQL chunks.
    kind: Mapped[str] = mapped_column(String(32), default="SHOP_KNOWLEDGE")
    business_id: Mapped[str | None] = mapped_column("business_id", String(64))
    voucher_type: Mapped[str] = mapped_column("voucher_type", String(16), default="NONE")
    original_name: Mapped[str] = mapped_column("original_name", String(255))
    storage_key: Mapped[str] = mapped_column("storage_key", String(500))
    mime_type: Mapped[str | None] = mapped_column("mime_type", String(100))
    file_size: Mapped[int] = mapped_column("file_size", BigInteger)
    file_hash: Mapped[str] = mapped_column("file_hash", String(64))
    version: Mapped[int] = mapped_column(Integer)
    status: Mapped[int] = mapped_column(Integer)
    chunk_count: Mapped[int] = mapped_column("chunk_count", Integer)
    error_message: Mapped[str | None] = mapped_column("error_message", String(500))
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class ShopKnowledgeChunk(Base):
    __tablename__ = "tb_shop_knowledge_chunk"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    document_id: Mapped[int] = mapped_column("document_id", BigInteger)
    shop_id: Mapped[int] = mapped_column("shop_id", BigInteger)
    document_version: Mapped[int] = mapped_column("document_version", Integer)
    chunk_no: Mapped[int] = mapped_column("chunk_no", Integer)
    title: Mapped[str | None] = mapped_column(String(200))
    section_title: Mapped[str | None] = mapped_column("section_title", String(200))
    content: Mapped[str] = mapped_column(Text)
    content_hash: Mapped[str] = mapped_column("content_hash", String(64))
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)


class KnowledgeIndexTask(Base):
    """MySQL outbox record used to rebuild pgvector and Elasticsearch safely."""

    __tablename__ = "tb_knowledge_index_task"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    document_id: Mapped[int] = mapped_column("document_id", BigInteger)
    document_version: Mapped[int] = mapped_column("document_version", Integer)
    task_type: Mapped[str] = mapped_column("task_type", String(20))
    status: Mapped[str] = mapped_column(String(20))
    retry_count: Mapped[int] = mapped_column("retry_count", Integer)
    error_message: Mapped[str | None] = mapped_column("error_message", String(500))
    next_retry_time: Mapped[datetime | None] = mapped_column("next_retry_time", DateTime)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)


class KnowledgeParseTask(Base):
    """Durable private-document parsing job; indexing starts only after approval."""

    __tablename__ = "tb_knowledge_parse_task"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    document_id: Mapped[int] = mapped_column("document_id", BigInteger)
    document_version: Mapped[int] = mapped_column("document_version", Integer)
    status: Mapped[str] = mapped_column(String(20))
    retry_count: Mapped[int] = mapped_column("retry_count", Integer)
    error_message: Mapped[str | None] = mapped_column("error_message", String(500))
    next_retry_time: Mapped[datetime | None] = mapped_column("next_retry_time", DateTime)
    create_time: Mapped[datetime | None] = mapped_column("create_time", DateTime)
    update_time: Mapped[datetime | None] = mapped_column("update_time", DateTime)
