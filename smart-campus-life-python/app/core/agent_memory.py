"""Optional PostgreSQL persistence for Agent conversations and long-term preferences.

Redis remains the low-latency cache.  Enabling this module gives the Python
service the same durable, append-only memory contract as the Java service
without making PostgreSQL a prerequisite for basic campus queries.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from threading import Lock
from typing import Any
from uuid import uuid4

import psycopg

from app.core.config import get_settings


settings = get_settings()
_schema_lock = Lock()
_schema_ready = False


def enabled() -> bool:
    return settings.agent_memory_persistence_enabled and bool(settings.agent_memory_database_url)


def _schema() -> str:
    schema = settings.agent_memory_schema_name
    if not schema.replace("_", "a").isalnum() or schema[:1].isdigit():
        raise ValueError("AGENT_MEMORY_SCHEMA_NAME 只能包含字母、数字和下划线，且不能以数字开头")
    return schema


def _connect() -> psycopg.Connection:
    return psycopg.connect(settings.agent_memory_database_url, connect_timeout=3)


def _ensure_schema(connection: psycopg.Connection) -> None:
    global _schema_ready
    if _schema_ready or not settings.agent_memory_initialize_schema:
        return
    with _schema_lock:
        if _schema_ready:
            return
        schema = _schema()
        with connection.cursor() as cursor:
            cursor.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            cursor.execute(f'''CREATE TABLE IF NOT EXISTS "{schema}".agent_conversation (
                conversation_id VARCHAR(64) PRIMARY KEY, user_id BIGINT NOT NULL, title VARCHAR(160),
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)''')
            cursor.execute(f'''CREATE TABLE IF NOT EXISTS "{schema}".agent_message (
                message_id VARCHAR(32) PRIMARY KEY, conversation_id VARCHAR(64) NOT NULL, user_id BIGINT NOT NULL,
                trace_id VARCHAR(32) NOT NULL, role VARCHAR(16) NOT NULL, content TEXT NOT NULL,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT uk_agent_message_trace_role UNIQUE (conversation_id, trace_id, role))''')
            cursor.execute(f'''CREATE TABLE IF NOT EXISTS "{schema}".agent_conversation_summary (
                summary_id VARCHAR(32) PRIMARY KEY, conversation_id VARCHAR(64) NOT NULL, user_id BIGINT NOT NULL,
                summary_text TEXT NOT NULL, covered_until TIMESTAMP NOT NULL, covered_message_id VARCHAR(32),
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)''')
            cursor.execute(f'''CREATE TABLE IF NOT EXISTS "{schema}".agent_user_memory (
                memory_id VARCHAR(32) PRIMARY KEY, user_id BIGINT NOT NULL, category VARCHAR(40) NOT NULL,
                memory_key VARCHAR(80) NOT NULL, memory_value VARCHAR(240) NOT NULL, scope VARCHAR(16) NOT NULL,
                status VARCHAR(16) NOT NULL, expires_at TIMESTAMP NULL,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT uk_agent_user_memory UNIQUE (user_id, category, memory_key, scope))''')
            cursor.execute(f'CREATE INDEX IF NOT EXISTS idx_agent_message_conversation_time ON "{schema}".agent_message (user_id, conversation_id, created_at DESC)')
            cursor.execute(f'CREATE INDEX IF NOT EXISTS idx_agent_memory_active ON "{schema}".agent_user_memory (user_id, status, expires_at)')
        connection.commit()
        _schema_ready = True


def append_message(user_id: int, conversation_id: str, trace_id: str, role: str, content: str) -> None:
    if not enabled():
        return
    with _connect() as connection:
        _ensure_schema(connection)
        schema = _schema()
        with connection.cursor() as cursor:
            cursor.execute(
                f'''INSERT INTO "{schema}".agent_conversation (conversation_id, user_id, title)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (conversation_id) DO UPDATE SET updated_at=CURRENT_TIMESTAMP''',
                (conversation_id, user_id, content[:160] or "新对话"),
            )
            cursor.execute(
                f'''INSERT INTO "{schema}".agent_message
                    (message_id, conversation_id, user_id, trace_id, role, content)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (conversation_id, trace_id, role) DO NOTHING''',
                (uuid4().hex, conversation_id, user_id, trace_id, role, content[:4000]),
            )
        connection.commit()


def recent_messages(user_id: int, conversation_id: str, limit: int = 16) -> list[dict[str, Any]]:
    if not enabled():
        return []
    with _connect() as connection:
        _ensure_schema(connection)
        schema = _schema()
        with connection.cursor() as cursor:
            cursor.execute(
                f'''SELECT message_id, trace_id, role, content, created_at FROM "{schema}".agent_message
                    WHERE user_id=%s AND conversation_id=%s ORDER BY created_at DESC, message_id DESC LIMIT %s''',
                (user_id, conversation_id, max(1, min(limit, 64))),
            )
            rows = cursor.fetchall()
    return [
        {"id": row[0], "traceId": row[1], "role": row[2], "content": row[3], "at": row[4].isoformat()}
        for row in reversed(rows)
    ]


def upsert_memory(user_id: int, memory: dict[str, Any]) -> None:
    if not enabled():
        return
    with _connect() as connection:
        _ensure_schema(connection)
        schema = _schema()
        with connection.cursor() as cursor:
            cursor.execute(
                f'''INSERT INTO "{schema}".agent_user_memory
                    (memory_id, user_id, category, memory_key, memory_value, scope, status, expires_at)
                    VALUES (%s, %s, %s, %s, %s, 'LONG_TERM', 'ACTIVE', %s)
                    ON CONFLICT (user_id, category, memory_key, scope) DO UPDATE
                    SET memory_value=EXCLUDED.memory_value, status='ACTIVE', expires_at=EXCLUDED.expires_at,
                        updated_at=CURRENT_TIMESTAMP''',
                (memory["id"], user_id, memory["category"], memory["category"], memory["value"][:240], datetime.now() + timedelta(days=180)),
            )
        connection.commit()


def summarize_if_needed(user_id: int, conversation_id: str, recent_window: int = 16) -> None:
    """Persist an immutable, fact-preserving rolling summary once history exceeds the live window.

    The production model may refine this text later; this deterministic baseline
    intentionally never invents user preferences or volatile coupon facts.
    """
    if not enabled():
        return
    with _connect() as connection:
        _ensure_schema(connection)
        schema = _schema()
        with connection.cursor() as cursor:
            cursor.execute(
                f'''SELECT message_id, role, content, created_at FROM "{schema}".agent_message
                    WHERE user_id=%s AND conversation_id=%s ORDER BY created_at ASC, message_id ASC LIMIT 120''',
                (user_id, conversation_id),
            )
            messages = cursor.fetchall()
            compressible = messages[:-max(recent_window, 2)]
            if len(compressible) < 4:
                return
            last_id, _, _, last_at = compressible[-1]
            cursor.execute(
                f'''SELECT covered_message_id FROM "{schema}".agent_conversation_summary
                    WHERE user_id=%s AND conversation_id=%s ORDER BY created_at DESC LIMIT 1''',
                (user_id, conversation_id),
            )
            previous = cursor.fetchone()
            if previous and previous[0] == last_id:
                return
            lines = [f"[{role}] {str(content)[:180]}" for _, role, content, _ in compressible[-24:]]
            summary = "历史对话事实（仅用于理解上下文）：\n" + "\n".join(lines)
            cursor.execute(
                f'''INSERT INTO "{schema}".agent_conversation_summary
                    (summary_id, conversation_id, user_id, summary_text, covered_until, covered_message_id)
                    VALUES (%s, %s, %s, %s, %s, %s)''',
                (uuid4().hex, conversation_id, user_id, summary[:1200], last_at, last_id),
            )
        connection.commit()


def remove_memory(user_id: int, memory_id: str) -> None:
    if not enabled():
        return
    with _connect() as connection:
        _ensure_schema(connection)
        with connection.cursor() as cursor:
            cursor.execute(f'DELETE FROM "{_schema()}".agent_user_memory WHERE user_id=%s AND memory_id=%s', (user_id, memory_id))
        connection.commit()


def clear_memories(user_id: int, category: str | None = None) -> None:
    if not enabled():
        return
    with _connect() as connection:
        _ensure_schema(connection)
        with connection.cursor() as cursor:
            if category:
                cursor.execute(f'DELETE FROM "{_schema()}".agent_user_memory WHERE user_id=%s AND category=%s', (user_id, category))
            else:
                cursor.execute(f'DELETE FROM "{_schema()}".agent_user_memory WHERE user_id=%s', (user_id,))
        connection.commit()
