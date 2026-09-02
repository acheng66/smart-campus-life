"""PostgreSQL outbox worker for LLM-backed rolling conversation summaries."""

import logging
import time
from datetime import datetime, timedelta

from app.core import agent_memory
from app.core.config import get_settings

logger = logging.getLogger("smart-campus-life.memory-worker")
settings = get_settings()


def _recover(connection) -> None:
    cutoff = datetime.now() - timedelta(seconds=settings.agent_memory_summary_processing_timeout_seconds)
    with connection.cursor() as cur:
        cur.execute(f'''UPDATE "{agent_memory._schema()}".agent_summary_task
            SET status=CASE WHEN retry_count + 1 >= %s THEN 'FAILED' ELSE 'PENDING' END,
                retry_count=retry_count+1, next_retry_time=CURRENT_TIMESTAMP,
                error_message='摘要任务处理超时，已回收', updated_at=CURRENT_TIMESTAMP
            WHERE status='PROCESSING' AND updated_at < %s''', (settings.agent_memory_summary_max_retries, cutoff))
    connection.commit()


def _process_summary_once() -> bool:
    if not agent_memory.enabled():
        return False
    with agent_memory._connect() as connection:
        agent_memory._ensure_schema(connection)
        _recover(connection)
        with connection.cursor() as cur:
            cur.execute(f'''SELECT task_id, user_id, conversation_id FROM "{agent_memory._schema()}".agent_summary_task
                WHERE status='PENDING' AND (next_retry_time IS NULL OR next_retry_time <= CURRENT_TIMESTAMP)
                ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 1''')
            task = cur.fetchone()
            if not task:
                return False
            cur.execute(f'''UPDATE "{agent_memory._schema()}".agent_summary_task
                SET status='PROCESSING', updated_at=CURRENT_TIMESTAMP WHERE task_id=%s''', (task[0],))
        connection.commit()
    task_id, user_id, conversation_id = task
    lock = None
    try:
        lock = agent_memory.acquire_summary_lock(user_id, conversation_id)
        if lock is None:
            raise RuntimeError("同一会话已有摘要任务执行中")
        agent_memory.summarize_conversation(user_id, conversation_id, lock_lease=lock)
        with agent_memory._connect() as connection:
            with connection.cursor() as cur:
                cur.execute(f'''UPDATE "{agent_memory._schema()}".agent_summary_task
                    SET status='DONE', error_message=NULL, updated_at=CURRENT_TIMESTAMP WHERE task_id=%s''', (task_id,))
            connection.commit()
    except Exception as error:
        logger.exception("memory summary task %s failed", task_id)
        with agent_memory._connect() as connection:
            with connection.cursor() as cur:
                cur.execute(f'''UPDATE "{agent_memory._schema()}".agent_summary_task
                    SET retry_count=retry_count+1,
                        status=CASE WHEN retry_count + 1 >= %s THEN 'FAILED' ELSE 'PENDING' END,
                        next_retry_time=CURRENT_TIMESTAMP + INTERVAL '5 seconds', error_message=%s,
                        updated_at=CURRENT_TIMESTAMP WHERE task_id=%s''',
                    (settings.agent_memory_summary_max_retries, str(error)[:500], task_id))
            connection.commit()
    finally:
        if lock is not None:
            agent_memory.release_summary_lock(lock)
    return True


def process_once() -> bool:
    """Give summaries and semantic-memory indexing one unit of work each."""
    summary_processed = _process_summary_once()
    vector_processed = agent_memory.process_vector_task_once()
    return summary_processed or vector_processed


def run() -> None:
    next_cleanup_at = 0.0
    while True:
        now = time.monotonic()
        if now >= next_cleanup_at:
            try:
                queued = agent_memory.enqueue_missing_vector_tasks()
                result = agent_memory.cleanup_retained_data()
                if result or queued:
                    logger.info("agent memory maintenance: backfillQueued=%s cleanup=%s", queued, result)
            except Exception:
                logger.exception("agent memory retention cleanup failed")
            next_cleanup_at = now + settings.agent_memory_cleanup_interval_seconds
        if not process_once():
            time.sleep(settings.agent_memory_summary_poll_seconds)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
