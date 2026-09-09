"""测试 Agent 工作流时间线、卡片脱敏和 SSE 事件顺序。"""

from datetime import datetime, timedelta

from fastapi.testclient import TestClient

from app.api.auth import current_user
from app.api.routers import agent as agent_router
from app.core import agent_runtime, harness as harness_module
from app.core.harness import OpenAICompatibleToolModel, ToolContext, ToolRegistry, ToolSpec
from app.main import app
from app.schemas import UserResponse


def test_transition_persists_explicit_stage_duration(monkeypatch) -> None:
    monkeypatch.setattr(agent_runtime, "_save", lambda *_args, **_kwargs: None)
    workflow = agent_runtime.start_workflow(None, "a" * 32, 7, "conversation-id_123", "问题")
    workflow["updatedAt"] = (datetime.now() - timedelta(seconds=1)).isoformat()

    agent_runtime.transition(None, workflow, "CONTEXT_LOADING", "CONTEXT_LOADING", "加载上下文")

    assert workflow["stageDurationsMs"]["CREATED"] >= 900
    assert workflow["state"] == "CONTEXT_LOADING"


def test_workflow_resolves_intents_before_tool_execution(monkeypatch) -> None:
    monkeypatch.setattr(agent_runtime, "_save", lambda *_args, **_kwargs: None)
    workflow = agent_runtime.start_workflow(None, "b" * 32, 7, "conversation-id_123", "推荐店铺")

    agent_runtime.transition(None, workflow, "CONTEXT_LOADING", "CONTEXT_LOADING", "加载上下文")
    agent_runtime.transition(None, workflow, "CONTEXT_READY", "CONTEXT_READY", "上下文就绪")
    agent_runtime.transition(None, workflow, "MODEL_PLANNING", "MODEL_SELECTED", "模型规划")
    agent_runtime.transition(None, workflow, "INTENTS_RESOLVED", "INTENTS_RESOLVED", "识别计划意图")
    agent_runtime.transition(None, workflow, "TOOLS_EXECUTED", "MODEL_RETURNED", "工具完成")
    agent_runtime.transition(None, workflow, "RESPONSE_VALIDATED", "RESPONSE_VALIDATED", "结果校验")

    assert workflow["state"] == "RESPONSE_VALIDATED"
    assert [item["to"] for item in workflow["transitions"]][-3:] == [
        "INTENTS_RESOLVED", "TOOLS_EXECUTED", "RESPONSE_VALIDATED",
    ]


def test_unavailable_model_marks_fallback_explicitly() -> None:
    run = OpenAICompatibleToolModel(
        base_url="https://example.invalid",
        api_key="",
        model="test",
        enabled=False,
    ).run(
        system="system",
        message="message",
        fallback="fallback",
        registry=ToolRegistry(),
        context=ToolContext(user_id=1, db=None),
    )

    assert run.answer == "fallback"
    assert run.fallback_used is True


def test_harness_reports_tool_plan_before_handler_execution(monkeypatch) -> None:
    events = []

    class FakeResponse:
        def __init__(self, message):
            self.message = message

        def raise_for_status(self):
            return None

        def json(self):
            return {"choices": [{"message": self.message}]}

    responses = iter([
        FakeResponse({
            "content": "",
            "tool_calls": [{
                "id": "call-1",
                "function": {"name": "echo", "arguments": '{"message":"ok"}'},
            }],
        }),
        FakeResponse({"content": "完成", "tool_calls": []}),
    ])

    class FakeClient:
        def post(self, *_args, **_kwargs):
            return next(responses)

    registry = ToolRegistry()
    registry.register(ToolSpec(
        "echo",
        "只读测试工具",
        {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        lambda _context, arguments: events.append(("execute", arguments["message"])) or {"answer": "ok"},
    ))
    monkeypatch.setattr(harness_module, "model_http_client", lambda: FakeClient())

    run = OpenAICompatibleToolModel(
        base_url="https://example.invalid",
        api_key="test-key",
        model="test",
        enabled=True,
    ).run(
        system="system",
        message="message",
        fallback="fallback",
        registry=registry,
        context=ToolContext(user_id=1, db=None),
        before_tool_execution=lambda names: events.append(("plan", names)),
    )

    assert events == [("plan", ["echo"]), ("execute", "ok")]
    assert run.tool_executions[0].status == "ok"


def test_trusted_card_snapshot_removes_one_time_action_token() -> None:
    snapshots = agent_router._trusted_card_snapshots([
        {
            "type": "voucher",
            "voucherId": 3,
            "title": "咖啡券",
            "actionLabel": "确认领取",
            "actionToken": "one-time-secret",
        }
    ])

    assert snapshots[0]["voucherId"] == 3
    assert "actionToken" not in snapshots[0]
    assert snapshots[0]["actionRequiresFreshConfirmation"] is True


def test_validated_answer_is_emitted_as_multiple_chunks() -> None:
    assert list(agent_router._answer_chunks("abcdefghijkl", chunk_size=5)) == ["abcde", "fghij", "kl"]


def test_sse_endpoint_consumes_live_queue_in_event_order(monkeypatch) -> None:
    def fake_chat(*_args, event_sink=None, **_kwargs):
        assert event_sink is not None
        event_sink({"type": "status", "code": "CONTEXT_LOADING", "state": "CONTEXT_LOADING"})
        event_sink({"type": "delta", "delta": "第一段"})
        event_sink({"type": "delta", "delta": "第二段"})
        event_sink({"type": "cards", "cards": [{"type": "shop", "shopId": 1}]})
        event_sink({"type": "complete", "code": "COMPLETED"})
        return {"executionTrace": {"state": "COMPLETED"}}, None

    monkeypatch.setattr(agent_router, "_chat", fake_chat)
    app.dependency_overrides[current_user] = lambda: UserResponse(id=7, nickName="test", role=0)
    try:
        response = TestClient(app).post("/agent/chat/stream", json={"message": "测试"})
    finally:
        app.dependency_overrides.pop(current_user, None)

    body = response.text
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert len(response.headers["x-agent-trace-id"]) == 32
    assert body.index("event: connected") < body.index("event: status")
    assert body.index("第一段") < body.index("第二段") < body.index("event: cards") < body.index("event: complete")
