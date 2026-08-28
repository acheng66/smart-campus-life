"""MySQL Outbox consumer for pgvector and Elasticsearch knowledge indexes."""

import logging
import time
from datetime import datetime, timedelta

from sqlalchemy import select, update

from app.core.config import get_settings
from app.core.rag import delete_document, is_configured, replace_document
from app.db import SessionLocal
from app.models import KnowledgeIndexTask, ShopKnowledgeChunk

logger = logging.getLogger("smart-campus-life.rag-worker")
settings = get_settings()


def process_once() -> bool:
    db = SessionLocal()
    try:
        task = db.scalar(
            select(KnowledgeIndexTask)
            .where(
                KnowledgeIndexTask.status == "PENDING",
                (KnowledgeIndexTask.next_retry_time.is_(None))
                | (KnowledgeIndexTask.next_retry_time <= datetime.now()),
            )
            .order_by(KnowledgeIndexTask.id)
            .with_for_update(skip_locked=True)
            .limit(1)
        )
        if task is None:
            return False
        task.status = "PROCESSING"
        db.commit()
        try:
            if task.task_type == "DELETE":
                delete_document(task.document_id)
            else:
                chunks = db.scalars(
                    select(ShopKnowledgeChunk).where(
                        ShopKnowledgeChunk.document_id == task.document_id,
                        ShopKnowledgeChunk.document_version == task.document_version,
                    )
                ).all()
                replace_document(
                    task.document_id,
                    [
                        {
                            "id": chunk.id,
                            "document_id": chunk.document_id,
                            "document_version": chunk.document_version,
                            "shop_id": chunk.shop_id,
                            "title": chunk.title,
                            "section_title": chunk.section_title,
                            "content": chunk.content,
                        }
                        for chunk in chunks
                    ],
                )
            db.execute(update(KnowledgeIndexTask).where(KnowledgeIndexTask.id == task.id).values(status="DONE"))
            db.commit()
        except Exception as error:
            db.rollback()
            retries = task.retry_count + 1
            status = "FAILED" if retries >= settings.rag_outbox_max_retries else "PENDING"
            db.execute(
                update(KnowledgeIndexTask)
                .where(KnowledgeIndexTask.id == task.id)
                .values(
                    status=status,
                    retry_count=retries,
                    error_message=str(error)[:500],
                    next_retry_time=(datetime.now() + timedelta(seconds=2**min(retries, 6)))
                    if status == "PENDING"
                    else None,
                )
            )
            db.commit()
            logger.exception("RAG index task id=%s failed", task.id)
        return True
    finally:
        db.close()


def run() -> None:
    if not is_configured():
        raise RuntimeError("RAG 未启用或未配置 RAG_EMBEDDING_API_KEY")
    while True:
        if not process_once():
            time.sleep(settings.rag_outbox_poll_seconds)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
