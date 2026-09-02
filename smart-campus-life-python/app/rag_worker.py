"""MySQL Outbox consumer for pgvector and Elasticsearch knowledge indexes."""

import logging
import time
from datetime import datetime, timedelta

from sqlalchemy import func, select, update

from app.core.config import get_settings
from app.core.rag import delete_document, index_inventory, is_configured, metadata_backfill_needed, replace_document, sync_shop_catalog
from app.db import SessionLocal
from app.models import KnowledgeIndexTask, Shop, ShopKnowledgeChunk, ShopKnowledgeDocument, ShopType, Voucher

logger = logging.getLogger("smart-campus-life.rag-worker")
settings = get_settings()


def _enqueue_reconciliation_task(db, document_id: int, document_version: int, task_type: str) -> None:
    active = db.scalar(
        select(KnowledgeIndexTask.id).where(
            KnowledgeIndexTask.document_id == document_id,
            KnowledgeIndexTask.document_version == document_version,
            KnowledgeIndexTask.task_type == task_type,
            KnowledgeIndexTask.status.in_(("PENDING", "PROCESSING")),
        )
    )
    if active is None:
        db.add(
            KnowledgeIndexTask(
                document_id=document_id,
                document_version=document_version,
                task_type=task_type,
                status="PENDING",
                retry_count=0,
            )
        )


def reconcile_once() -> dict[str, int]:
    """Compare MySQL source chunks with both external indexes and enqueue repairs."""
    db = SessionLocal()
    try:
        source_rows = db.execute(
            select(
                ShopKnowledgeDocument.id,
                ShopKnowledgeDocument.version,
                func.count(ShopKnowledgeChunk.id),
            )
            .join(ShopKnowledgeChunk, ShopKnowledgeChunk.document_id == ShopKnowledgeDocument.id)
            .where(
                ShopKnowledgeDocument.status == 3,
                ShopKnowledgeChunk.document_version == ShopKnowledgeDocument.version,
            )
            .group_by(ShopKnowledgeDocument.id, ShopKnowledgeDocument.version)
        ).all()
        source = {(int(doc_id), int(version)): int(count) for doc_id, version, count in source_rows}
        postgres, elastic = index_inventory()
        repairs = 0
        needs_metadata_backfill = metadata_backfill_needed()
        for key, expected_count in source.items():
            if needs_metadata_backfill or postgres.get(key) != expected_count or elastic.get(key) != expected_count:
                _enqueue_reconciliation_task(db, key[0], key[1], "UPSERT")
                repairs += 1
        for document_id, document_version in (set(postgres) | set(elastic)) - set(source):
            _enqueue_reconciliation_task(db, document_id, document_version, "DELETE")
            repairs += 1
        db.commit()
        result = {"source": len(source), "postgres": len(postgres), "elasticsearch": len(elastic), "metadataBackfill": int(needs_metadata_backfill), "repairs": repairs}
        if repairs:
            logger.warning("RAG index reconciliation enqueued repairs: %s", result)
        return result
    finally:
        db.close()


def sync_shop_catalog_once() -> dict[str, int]:
    """Build semantic merchant profiles from MySQL; availability is rechecked at query time."""
    db = SessionLocal()
    try:
        type_names = {item.id: item.name or "" for item in db.scalars(select(ShopType)).all()}
        vouchers_by_shop: dict[int, int] = {}
        for voucher in db.scalars(select(Voucher).where(Voucher.status == 1)).all():
            vouchers_by_shop[voucher.shop_id] = vouchers_by_shop.get(voucher.shop_id, 0) + 1
        rows = []
        for shop in db.scalars(select(Shop)).all():
            price = (shop.avg_price or 0) / 100 if (shop.avg_price or 0) >= 100 else (shop.avg_price or 0)
            score = (shop.score or 0) / 10
            tags = "有上架优惠券" if vouchers_by_shop.get(shop.id) else ""
            rows.append({"id": shop.id, "name": shop.name, "type_name": type_names.get(shop.type_id, ""),
                         "area": shop.area or shop.address or "", "avg_price_yuan": price, "score": score,
                         "x": shop.x, "y": shop.y, "tags": tags})
        return sync_shop_catalog(rows)
    finally:
        db.close()


def recover_stale_processing_tasks(db) -> int:
    """Return abandoned PROCESSING tasks to the retry state after a worker crash."""
    cutoff = datetime.now() - timedelta(seconds=settings.rag_outbox_processing_timeout_seconds)
    tasks = db.scalars(
        select(KnowledgeIndexTask)
        .where(KnowledgeIndexTask.status == "PROCESSING", KnowledgeIndexTask.update_time < cutoff)
        .with_for_update(skip_locked=True)
    ).all()
    for task in tasks:
        retries = task.retry_count + 1
        exhausted = retries >= settings.rag_outbox_max_retries
        task.retry_count = retries
        task.status = "FAILED" if exhausted else "PENDING"
        task.error_message = "索引任务处理超时，已回收"[:500]
        task.next_retry_time = None if exhausted else datetime.now()
    if tasks:
        db.commit()
        logger.warning("recovered %s stale RAG index task(s)", len(tasks))
    return len(tasks)


def process_once() -> bool:
    db = SessionLocal()
    try:
        recover_stale_processing_tasks(db)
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
        task_id = task.id
        task.status = "PROCESSING"
        db.commit()
        try:
            task = db.get(KnowledgeIndexTask, task_id)
            if task is None:
                return True
            if task.task_type == "DELETE":
                # A delayed delete may only remove the version it was created for.
                delete_document(task.document_id, task.document_version)
            else:
                document = db.get(ShopKnowledgeDocument, task.document_id)
                if document is None or document.status != 3 or document.version != task.document_version:
                    task.status = "DONE"
                    task.error_message = "索引任务版本已过期，跳过执行"
                    task.next_retry_time = None
                    db.commit()
                    return True
                chunks = db.scalars(
                    select(ShopKnowledgeChunk).where(
                        ShopKnowledgeChunk.document_id == task.document_id,
                        ShopKnowledgeChunk.document_version == task.document_version,
                    )
                ).all()
                replace_document(
                    task.document_id,
                    task.document_version,
                    [
                        {
                            "id": chunk.id,
                            "physical_id": f"knowledge:{chunk.id}",
                            "business_id": document.business_id or f"document:{document.id}",
                            "kind": document.kind,
                            "voucher_type": document.voucher_type,
                            "status": "PUBLISHED",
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
            db.execute(
                update(KnowledgeIndexTask)
                .where(KnowledgeIndexTask.id == task.id)
                .values(status="DONE", error_message=None, next_retry_time=None)
            )
            db.commit()
        except Exception as error:
            db.rollback()
            task = db.get(KnowledgeIndexTask, task_id)
            if task is None:
                raise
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
            logger.exception("RAG index task id=%s failed", task_id)
        return True
    finally:
        db.close()


def run() -> None:
    if not is_configured():
        raise RuntimeError("RAG 未启用或未配置 RAG_EMBEDDING_API_KEY")
    next_reconcile_at = 0.0
    next_shop_sync_at = 0.0
    while True:
        now = time.monotonic()
        if now >= next_reconcile_at:
            try:
                reconcile_once()
            except Exception:
                logger.exception("RAG index reconciliation failed")
            next_reconcile_at = now + settings.rag_reconcile_interval_seconds
        if now >= next_shop_sync_at:
            try:
                result = sync_shop_catalog_once()
                logger.info("merchant search catalog synced: %s", result)
            except Exception:
                logger.exception("merchant search catalog sync failed")
            next_shop_sync_at = now + settings.rag_shop_sync_interval_seconds
        if not process_once():
            time.sleep(settings.rag_outbox_poll_seconds)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
