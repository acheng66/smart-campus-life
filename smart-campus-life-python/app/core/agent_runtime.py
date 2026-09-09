"""校园助手运行时状态：Redis 会话、工作流状态机和异常工作流回收。

本模块只管理 Agent 的执行状态和短期会话，不包含商户、优惠券等业务查询。
业务读写仍由普通服务处理，状态机只负责记录“执行到了哪里、耗时多久、
最终成功还是失败”。
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from redis import Redis


# 工作流用于近期排障，保留 7 天；Redis 短期会话只保留 24 小时。
WORKFLOW_TTL_SECONDS = 7 * 24 * 60 * 60
CONVERSATION_TTL_SECONDS = 24 * 60 * 60
# 超过 30 分钟没有推进的非终态工作流，会在服务启动时回收为 FAILED。
WORKFLOW_STALE_SECONDS = 30 * 60
MAX_RECENT_WORKFLOWS = 50
MAX_CONVERSATION_MESSAGES = 16
MAX_CONTEXT_CHARS = 6000

# COMPLETED 和 FAILED 都是终态，进入后不允许再次执行或转换。
TERMINAL_STATES = {"COMPLETED", "FAILED"}
# 状态转换白名单。每个集合表示当前状态唯一允许到达的下一状态，
# 防止跳过上下文、工具执行或结果校验，也防止已结束任务被重复执行。
ALLOWED_TRANSITIONS = {
    "CREATED": {"CONTEXT_LOADING", "DETERMINISTIC_RUNNING", "FAILED"},
    "CONTEXT_LOADING": {"CONTEXT_READY", "DETERMINISTIC_RUNNING", "FAILED"},
    "CONTEXT_READY": {"MODEL_PLANNING", "DETERMINISTIC_RUNNING", "FAILED"},
    "MODEL_PLANNING": {"INTENTS_RESOLVED", "DETERMINISTIC_RUNNING", "FAILED"},
    "INTENTS_RESOLVED": {"TOOLS_EXECUTED", "DETERMINISTIC_RUNNING", "RESPONSE_VALIDATED", "FAILED"},
    "TOOLS_EXECUTED": {"RESPONSE_VALIDATED", "DETERMINISTIC_RUNNING", "FAILED"},
    "DETERMINISTIC_RUNNING": {"INTENTS_RESOLVED", "FAILED"},
    "RESPONSE_VALIDATED": {"COMPLETED", "FAILED"},
}


def workflow_key(trace_id: str) -> str:
    """单次 Agent 执行的完整 JSON 快照。"""
    return f"agent:workflow:{trace_id}"


def recent_workflow_key(user_id: int) -> str:
    """某个用户最近 50 次 Agent 执行的 traceId 列表。"""
    return f"agent:workflows:{user_id}"


def active_workflow_key() -> str:
    """所有尚未进入终态的 traceId 集合，供超时恢复扫描。"""
    return "agent:workflow:active"


def conversation_key(user_id: int, conversation_id: str) -> str:
    """用户某段会话的 Redis 短期消息列表。"""
    return f"agent:conversation:{user_id}:{conversation_id}"


def purge_conversation(redis: Redis, user_id: int, conversation_id: str) -> int:
    """用户删除会话时，移除这段会话的 Redis 短期消息。"""
    return int(redis.delete(conversation_key(user_id, conversation_id)))


def purge_user_state(redis: Redis, user_id: int) -> int:
    """删除用户的短期会话和工作流快照，使用 SCAN 避免阻塞式全量 KEYS。"""
    conversation_keys = list(redis.scan_iter(match=f"agent:conversation:{user_id}:*", count=100))
    workflow_ids = list(redis.lrange(recent_workflow_key(user_id), 0, -1))
    pipeline = redis.pipeline()
    if conversation_keys:
        pipeline.delete(*conversation_keys)
    if workflow_ids:
        pipeline.delete(*(workflow_key(trace_id) for trace_id in workflow_ids))
        pipeline.srem(active_workflow_key(), *workflow_ids)
    pipeline.delete(recent_workflow_key(user_id))
    results = pipeline.execute()
    return sum(int(value or 0) for value in results)


def resolve_conversation_id(requested_id: str | None) -> str:
    """复用格式合法的会话 ID，否则生成新 ID，避免任意 Redis Key 注入。"""
    if requested_id and re.fullmatch(r"[A-Za-z0-9_-]{16,64}", requested_id):
        return requested_id
    return uuid4().hex


def _now() -> str:
    return datetime.now().isoformat()


def _text(value: str | None, limit: int) -> str:
    return (value or "").replace("\n", " ").replace("\r", " ").strip()[:limit]


def _elapsed_ms(started_at: str | None, finished_at: datetime) -> int:
    try:
        started = datetime.fromisoformat(started_at or "")
    except (TypeError, ValueError):
        return 0
    return max(0, round((finished_at - started).total_seconds() * 1000))


def _record_stage_duration(workflow: dict[str, Any], state: str | None, finished_at: datetime) -> None:
    """在离开状态时累计该阶段耗时，同一状态重复进入时继续累加。"""
    if not state:
        return
    durations = workflow.setdefault("stageDurationsMs", {})
    durations[state] = int(durations.get(state, 0)) + _elapsed_ms(workflow.get("updatedAt"), finished_at)


def _save(redis: Redis, workflow: dict[str, Any], create_index: bool = False) -> None:
    """原子批量保存快照，并维护“最近执行”和“活跃执行”两个索引。

    create_index 只在创建工作流时为 True。普通状态更新只覆盖快照；进入
    COMPLETED/FAILED 时会从活跃集合移除，但快照仍按 7 天 TTL 保留。
    """
    pipeline = redis.pipeline()
    # 每次转换都覆盖为最新完整快照，并刷新该快照的 7 天 TTL。
    pipeline.setex(workflow_key(workflow["traceId"]), WORKFLOW_TTL_SECONDS, json.dumps(workflow, ensure_ascii=False))
    if create_index:
        # LPUSH 保证最新执行排在最前；LTRIM 限制每个用户最多保留 50 个索引。
        pipeline.lpush(recent_workflow_key(workflow["userId"]), workflow["traceId"])
        pipeline.ltrim(recent_workflow_key(workflow["userId"]), 0, MAX_RECENT_WORKFLOWS - 1)
        pipeline.expire(recent_workflow_key(workflow["userId"]), WORKFLOW_TTL_SECONDS)
        # 活跃集合只存 traceId，启动恢复无需扫描全部 Redis Key。
        pipeline.sadd(active_workflow_key(), workflow["traceId"])
    if workflow["state"] in TERMINAL_STATES:
        # 终态不再参与超时扫描，最终快照本身仍然保留。
        pipeline.srem(active_workflow_key(), workflow["traceId"])
    # 统一提交，减少 Redis 网络往返并保持同一次快照更新的一致性。
    pipeline.execute()


def start_workflow(redis: Redis, trace_id: str, user_id: int, conversation_id: str, question: str) -> dict[str, Any]:
    """创建 CREATED 快照并建立用户索引、活跃索引。"""
    now = _now()
    workflow = {
        "traceId": trace_id,
        "userId": user_id,
        "conversationId": conversation_id,
        # 执行轨迹只保存最多 300 字，限制快照体积和敏感文本暴露范围。
        "question": _text(question, 300),
        "state": "CREATED",
        "createdAt": now,
        "updatedAt": now,
        "transitions": [{"from": None, "to": "CREATED", "event": "WORKFLOW_CREATED", "detail": "请求已进入 Agent 主链路", "at": now}],
        # 后续每次 transition() 会把离开状态的耗时累计到这里。
        "stageDurationsMs": {},
        "toolCalls": [],
        "ragHitCount": 0,
        "fallback": False,
    }
    _save(redis, workflow, create_index=True)
    return workflow


def transition(redis: Redis, workflow: dict[str, Any], target: str, event: str, detail: str = "") -> None:
    """校验并完成一次状态转换，同时记录事件、阶段耗时和 Redis 快照。"""
    source = workflow.get("state")
    # 终态禁止继续推进；其他状态只能前往 ALLOWED_TRANSITIONS 声明的目标。
    if source in TERMINAL_STATES or target not in ALLOWED_TRANSITIONS.get(source, set()):
        raise ValueError(f"非法 Agent 工作流状态转换: {source} -> {target}")
    now_value = datetime.now()
    now = now_value.isoformat()
    # 转换发生时，当前时刻就是上一个状态的结束时间。
    _record_stage_duration(workflow, source, now_value)
    workflow["state"] = target
    workflow["updatedAt"] = now
    # state 表示当前阶段；event/detail 说明为什么进入该阶段。
    workflow.setdefault("transitions", []).append(
        {"from": source, "to": target, "event": _text(event, 60), "detail": _text(detail, 200), "at": now}
    )
    _save(redis, workflow)


def complete(redis: Redis, workflow: dict[str, Any], trace: dict[str, Any]) -> None:
    """合并最终执行轨迹，进入 COMPLETED，并从活跃集合移除。"""
    # transitions 以状态机内的版本为准，避免外部 trace 覆盖已记录的转换历史。
    workflow.update({key: value for key, value in trace.items() if key != "transitions"})
    transition(redis, workflow, "COMPLETED", "WORKFLOW_COMPLETED", "回答已返回给当前用户")
    workflow["completedAt"] = workflow["updatedAt"]
    _save(redis, workflow)


def fail(redis: Redis, workflow: dict[str, Any], error: Exception, event: str = "WORKFLOW_FAILED") -> None:
    """把任意非终态工作流立即收口为 FAILED，并保存有限错误信息。"""
    if workflow.get("state") in TERMINAL_STATES:
        return
    now_value = datetime.now()
    now = now_value.isoformat()
    source = workflow.get("state")
    _record_stage_duration(workflow, source, now_value)
    workflow.update(
        {
            "state": "FAILED",
            "updatedAt": now,
            "completedAt": now,
            "failureType": error.__class__.__name__,
            # 轨迹只保留有限错误摘要，完整堆栈由服务端日志负责。
            "failureMessage": _text(str(error) or "未知错误", 200),
        }
    )
    workflow.setdefault("transitions", []).append(
        {"from": source, "to": "FAILED", "event": _text(event, 60), "detail": workflow["failureMessage"], "at": now}
    )
    _save(redis, workflow)


def append_message(redis: Redis, user_id: int, conversation_id: str, trace_id: str, role: str, content: str) -> None:
    """追加一条短期会话消息，并限制条数、内容长度和保存时间。"""
    message = {"id": uuid4().hex, "traceId": trace_id, "role": role, "content": _text(content, 4000), "at": _now()}
    pipeline = redis.pipeline()
    pipeline.lpush(conversation_key(user_id, conversation_id), json.dumps(message, ensure_ascii=False))
    pipeline.ltrim(conversation_key(user_id, conversation_id), 0, MAX_CONVERSATION_MESSAGES - 1)
    pipeline.expire(conversation_key(user_id, conversation_id), CONVERSATION_TTL_SECONDS)
    pipeline.execute()


def recent_context(redis: Redis, user_id: int, conversation_id: str, excluded_trace_id: str | None = None) -> str:
    """按对话顺序读取近期上下文，并排除本次 trace，避免问题重复注入。"""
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
    """回收中断工作流：只标记失败并保留现场，不自动重放过期请求。"""
    recovered = 0
    # updatedAt 早于该时间的活跃任务，视为超过 30 分钟没有推进。
    deadline = datetime.now() - timedelta(seconds=WORKFLOW_STALE_SECONDS)
    # 只扫描活跃集合，避免在生产 Redis 上使用全量 KEYS。
    for trace_id in redis.smembers(active_workflow_key()) or []:
        raw = redis.get(workflow_key(trace_id))
        if not raw:
            # 快照已经过期或丢失时，同时清理悬空的活跃索引。
            redis.srem(active_workflow_key(), trace_id)
            continue
        try:
            workflow = json.loads(raw)
            updated = datetime.fromisoformat(workflow["updatedAt"])
        except (KeyError, TypeError, ValueError):
            # 无法解析的快照不能安全恢复执行，只移除活跃索引。
            redis.srem(active_workflow_key(), trace_id)
            continue
        if workflow.get("state") not in TERMINAL_STATES and updated < deadline:
            # 旧请求可能依赖已经变化的库存和资格，因此终止并保留失败轨迹。
            fail(redis, workflow, RuntimeError("工作流超过 30 分钟未推进"), "STALE_WORKFLOW_RECOVERED")
            recovered += 1
    return recovered
