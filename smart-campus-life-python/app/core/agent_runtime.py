"""Stateful, Redis-backed primitives for the controlled campus Agent.

They deliberately do not contain business queries.  This keeps the agent's
orchestration observable while the actual reads and writes remain in the
normal, permission-checked application services.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from redis import Redis


WORKFLOW_TTL_SECONDS = 7 * 24 * 60 * 60
CONVERSATION_TTL_SECONDS = 24 * 60 * 60
WORKFLOW_STALE_SECONDS = 30 * 60
MAX_RECENT_WORKFLOWS = 50
MAX_CONVERSATION_MESSAGES = 16
MAX_CONTEXT_CHARS = 6000

TERMINAL_STATES = {"COMPLETED", "FAILED"}
ALLOWED_TRANSITIONS = {
    "CREATED": {"INTENT_RESOLVED", "DETERMINISTIC_RUNNING", "FAILED"},
    "INTENT_RESOLVED": {"CONTEXT_LOADING", "DETERMINISTIC_RUNNING", "FAILED"},
    "CONTEXT_LOADING": {"CONTEXT_READY", "DETERMINISTIC_RUNNING", "FAILED"},
    "CONTEXT_READY": {"MODEL_PLANNING", "DETERMINISTIC_RUNNING", "FAILED"},
    "MODEL_PLANNING": {"TOOLS_EXECUTED", "DETERMINISTIC_RUNNING", "FAILED"},
    "TOOLS_EXECUTED": {"RESPONSE_VALIDATED", "DETERMINISTIC_RUNNING", "FAILED"},
    "DETERMINISTIC_RUNNING": {"RESPONSE_VALIDATED", "FAILED"},
    "RESPONSE_VALIDATED": {"COMPLETED", "FAILED"},
}


def workflow_key(trace_id: str) -> str:
    return f"agent:workflow:{trace_id}"


def recent_workflow_key(user_id: int) -> str:
    return f"agent:workflows:{user_id}"


def active_workflow_key() -> str:
    return "agent:workflow:active"


def conversation_key(user_id: int, conversation_id: str) -> str:
    return f"agent:conversation:{user_id}:{conversation_id}"


def resolve_conversation_id(requested_id: str | None) -> str:
    if requested_id and re.fullmatch(r"[A-Za-z0-9_-]{16,64}", requested_id):
        return requested_id
    return uuid4().hex


def _now() -> str:
    return datetime.now().isoformat()


def _text(value: str | None, limit: int) -> str:
    return (value or "").replace("\n", " ").replace("\r", " ").strip()[:limit]


def _save(redis: Redis, workflow: dict[str, Any], create_index: bool = False) -> None:
    pipeline = redis.pipeline()
    pipeline.setex(workflow_key(workflow["traceId"]), WORKFLOW_TTL_SECONDS, json.dumps(workflow, ensure_ascii=False))
    if create_index:
        pipeline.lpush(recent_workflow_key(workflow["userId"]), workflow["traceId"])
        pipeline.ltrim(recent_workflow_key(workflow["userId"]), 0, MAX_RECENT_WORKFLOWS - 1)
        pipeline.expire(recent_workflow_key(workflow["userId"]), WORKFLOW_TTL_SECONDS)
        pipeline.sadd(active_workflow_key(), workflow["traceId"])
    if workflow["state"] in TERMINAL_STATES:
        pipeline.srem(active_workflow_key(), workflow["traceId"])
    pipeline.execute()


def start_workflow(redis: Redis, trace_id: str, user_id: int, conversation_id: str, question: str) -> dict[str, Any]:
    now = _now()
    workflow = {
        "traceId": trace_id,
        "userId": user_id,
        "conversationId": conversation_id,
        "question": _text(question, 300),
        "state": "CREATED",
        "createdAt": now,
        "updatedAt": now,
        "transitions": [{"from": None, "to": "CREATED", "event": "WORKFLOW_CREATED", "detail": "请求已进入 Agent 主链路", "at": now}],
        "toolCalls": [],
        "ragHitCount": 0,
        "fallback": False,
    }
    _save(redis, workflow, create_index=True)
    return workflow


def transition(redis: Redis, workflow: dict[str, Any], target: str, event: str, detail: str = "") -> None:
    source = workflow.get("state")
    if source in TERMINAL_STATES or target not in ALLOWED_TRANSITIONS.get(source, set()):
        raise ValueError(f"非法 Agent 工作流状态转换: {source} -> {target}")
    now = _now()
    workflow["state"] = target
    workflow["updatedAt"] = now
    workflow.setdefault("transitions", []).append(
        {"from": source, "to": target, "event": _text(event, 60), "detail": _text(detail, 200), "at": now}
    )
    _save(redis, workflow)


def complete(redis: Redis, workflow: dict[str, Any], trace: dict[str, Any]) -> None:
    workflow.update({key: value for key, value in trace.items() if key != "transitions"})
    transition(redis, workflow, "COMPLETED", "WORKFLOW_COMPLETED", "回答已返回给当前用户")
    workflow["completedAt"] = workflow["updatedAt"]
    _save(redis, workflow)


def fail(redis: Redis, workflow: dict[str, Any], error: Exception, event: str = "WORKFLOW_FAILED") -> None:
    if workflow.get("state") in TERMINAL_STATES:
        return
    now = _now()
    source = workflow.get("state")
    workflow.update(
        {
            "state": "FAILED",
            "updatedAt": now,
            "completedAt": now,
            "failureType": error.__class__.__name__,
            "failureMessage": _text(str(error) or "未知错误", 200),
        }
    )
    workflow.setdefault("transitions", []).append(
        {"from": source, "to": "FAILED", "event": _text(event, 60), "detail": workflow["failureMessage"], "at": now}
    )
    _save(redis, workflow)


def append_message(redis: Redis, user_id: int, conversation_id: str, trace_id: str, role: str, content: str) -> None:
    message = {"id": uuid4().hex, "traceId": trace_id, "role": role, "content": _text(content, 4000), "at": _now()}
    pipeline = redis.pipeline()
    pipeline.lpush(conversation_key(user_id, conversation_id), json.dumps(message, ensure_ascii=False))
    pipeline.ltrim(conversation_key(user_id, conversation_id), 0, MAX_CONVERSATION_MESSAGES - 1)
    pipeline.expire(conversation_key(user_id, conversation_id), CONVERSATION_TTL_SECONDS)
    pipeline.execute()


def recent_context(redis: Redis, user_id: int, conversation_id: str, excluded_trace_id: str | None = None) -> str:
    raw_messages = redis.lrange(conversation_key(user_id, conversation_id), 0, MAX_CONVERSATION_MESSAGES - 1)
    messages: list[dict[str, Any]] = []
    for raw in reversed(raw_messages or []):
        try:
            message = json.loads(raw)
        except (TypeError, ValueError):
            continue
        if message.get("traceId") != excluded_trace_id and message.get("content"):
            messages.append(message)
    lines: list[str] = []
    used = 0
    for message in reversed(messages):
        line = f"[{message.get('role', 'user')}] {_text(message.get('content'), 800)}"
        if used >= MAX_CONTEXT_CHARS:
            break
        lines.append(line[-(MAX_CONTEXT_CHARS - used):])
        used += len(line) + 1
    return "\n".join(reversed(lines)) or "无"


def recover_stale_workflows(redis: Redis) -> int:
    """Mark interrupted workflows failed; never replay a potentially stale business request."""
    recovered = 0
    deadline = datetime.now() - timedelta(seconds=WORKFLOW_STALE_SECONDS)
    for trace_id in redis.smembers(active_workflow_key()) or []:
        raw = redis.get(workflow_key(trace_id))
        if not raw:
            redis.srem(active_workflow_key(), trace_id)
            continue
        try:
            workflow = json.loads(raw)
            updated = datetime.fromisoformat(workflow["updatedAt"])
        except (KeyError, TypeError, ValueError):
            redis.srem(active_workflow_key(), trace_id)
            continue
        if workflow.get("state") not in TERMINAL_STATES and updated < deadline:
            fail(redis, workflow, RuntimeError("工作流超过 30 分钟未推进"), "STALE_WORKFLOW_RECOVERED")
            recovered += 1
    return recovered
