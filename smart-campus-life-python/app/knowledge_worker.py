"""Private knowledge parser worker: extract, OCR and chunk outside API requests."""

import logging
import time
from datetime import datetime, timedelta
from hashlib import sha256

from sqlalchemy import delete, select, update

from app.core.config import get_settings, project_path
from app.core.knowledge_parser import KnowledgeParseError, parse_and_chunk
from app.core.knowledge_security import ensure_safe_retrieved_content
from app.db import SessionLocal
from app.models import KnowledgeParseTask, ShopKnowledgeChunk, ShopKnowledgeDocument

logger = logging.getLogger("smart-campus-life.knowledge-worker")
settings = get_settings()
knowledge_root = project_path(settings.knowledge_upload_dir)


def _parse_chunks(document: ShopKnowledgeDocument) -> list:
    path = (knowledge_root / document.storage_key).resolve()
    try:
        path.relative_to(knowledge_root)
    except ValueError as exc:
        raise KnowledgeParseError("知识资料存储路径不合法") from exc
    if not path.is_file():
        raise KnowledgeParseError("知识资料原文件不存在")
    return parse_and_chunk(
        path.read_bytes(),
        document.original_name,
        document.mime_type,
        tika_server_url=settings.knowledge_tika_server_url,
        ocr_enabled=settings.knowledge_ocr_enabled,
        ocr_languages=settings.knowledge_ocr_languages,
        ocr_min_chars_per_page=settings.knowledge_ocr_min_chars_per_page,
        ocr_dpi=settings.knowledge_ocr_dpi,
        chunk_max_chars=settings.knowledge_chunk_max_chars,
        chunk_overlap_paragraphs=settings.knowledge_chunk_overlap_paragraphs,
        default_section_title=document.title,
    )


def recover_stale_parse_tasks(db) -> int:
    """Make a killed parser process retryable without silently losing an upload."""
    cutoff = datetime.now() - timedelta(seconds=settings.knowledge_parse_processing_timeout_seconds)
    tasks = db.scalars(
        select(KnowledgeParseTask)
        .where(KnowledgeParseTask.status == "PROCESSING", KnowledgeParseTask.update_time < cutoff)
        .with_for_update(skip_locked=True)
    ).all()
    for task in tasks:
        retries = task.retry_count + 1
        exhausted = retries >= settings.knowledge_parse_max_retries
        task.retry_count = retries
        task.status = "FAILED" if exhausted else "PENDING"
        task.error_message = "解析任务处理超时，已回收"[:500]
        task.next_retry_time = None if exhausted else datetime.now()
        if exhausted:
            db.execute(
                update(ShopKnowledgeDocument)
                .where(ShopKnowledgeDocument.id == task.document_id, ShopKnowledgeDocument.version == task.document_version)
                .values(status=4, error_message="解析任务处理超时")
            )
    if tasks:
        db.commit()
        logger.warning("recovered %s stale knowledge parse task(s)", len(tasks))
    return len(tasks)


def process_once() -> bool:
    db = SessionLocal()
    try:
        recover_stale_parse_tasks(db)
        task = db.scalar(
            select(KnowledgeParseTask)
            .where(
                KnowledgeParseTask.status == "PENDING",
                (KnowledgeParseTask.next_retry_time.is_(None))
                | (KnowledgeParseTask.next_retry_time <= datetime.now()),
            )
            .order_by(KnowledgeParseTask.id)
            .with_for_update(skip_locked=True)
            .limit(1)
        )
        if task is None:
            return False
        task_id = task.id
        task.status = "PROCESSING"
        db.commit()
        try:
            task = db.get(KnowledgeParseTask, task_id)
            document = db.get(ShopKnowledgeDocument, task.document_id) if task else None
            if task is None:
                return True
            if document is None or document.status == 5 or document.version != task.document_version:
                task.status = "DONE"
                task.error_message = "文档版本已被替换或删除"
                db.commit()
                return True
            chunks = _parse_chunks(document)
            ensure_safe_retrieved_content(chunks)
            db.execute(delete(ShopKnowledgeChunk).where(ShopKnowledgeChunk.document_id == document.id))
            db.add_all(
                [
                    ShopKnowledgeChunk(
                        document_id=document.id,
                        shop_id=document.shop_id,
                        document_version=document.version,
                        chunk_no=index,
                        title=document.title,
                        section_title=chunk.section_title,
                        content=chunk.content,
                        content_hash=sha256(chunk.content.encode()).hexdigest(),
                    )
                    for index, chunk in enumerate(chunks)
                ]
            )
            document.status = 2
            document.chunk_count = len(chunks)
            document.error_message = None
            task.status = "DONE"
            task.error_message = None
            task.next_retry_time = None
            db.commit()
        except Exception as error:
            db.rollback()
            task = db.get(KnowledgeParseTask, task_id)
            if task is None:
                raise
            retries = task.retry_count + 1
            exhausted = retries >= settings.knowledge_parse_max_retries
            task.retry_count = retries
            task.status = "FAILED" if exhausted else "PENDING"
            task.error_message = str(error)[:500]
            task.next_retry_time = None if exhausted else datetime.now() + timedelta(seconds=2**min(retries, 6))
            if exhausted:
                db.execute(
                    update(ShopKnowledgeDocument)
                    .where(
                        ShopKnowledgeDocument.id == task.document_id,
                        ShopKnowledgeDocument.version == task.document_version,
                    )
                    .values(status=4, error_message=str(error)[:500])
                )
            db.commit()
            logger.exception("knowledge parse task id=%s failed", task_id)
        return True
    finally:
        db.close()


def run() -> None:
    while True:
        if not process_once():
            time.sleep(settings.knowledge_parse_poll_seconds)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
