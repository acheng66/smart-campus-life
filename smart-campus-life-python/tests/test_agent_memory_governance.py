"""测试 Agent 记忆治理：偏好提取、脱敏与不可信输入拦截。"""

from app.api.routers import agent as agent_router
from app.core import agent_memory


def test_preference_id_is_stable_for_its_durable_identity() -> None:
    memory_key, scope = agent_router._memory_identity("BUDGET")

    first = agent_router._memory_id(7, "BUDGET", memory_key, scope)
    second = agent_router._memory_id(7, "BUDGET", memory_key, scope)
    other_user = agent_router._memory_id(8, "BUDGET", memory_key, scope)

    assert first == second
    assert first != other_user
    assert len(first) == 32


def test_durable_message_redaction_removes_common_direct_identifiers() -> None:
    result = agent_memory._redact_sensitive_text(
        "我的手机号是13800138000，邮箱为alice@example.com，密钥 sk-abcdefghijklmnop"
    )

    assert "13800138000" not in result
    assert "alice@example.com" not in result
    assert "sk-abcdefghijklmnop" not in result
    assert "[手机号已脱敏]" in result
    assert "[邮箱已脱敏]" in result
    assert "[密钥已脱敏]" in result


def test_model_preference_candidate_requires_explicit_evidence_and_confidence() -> None:
    message = "我对花生过敏，人均预算不超过 35 元"

    allergy = agent_router._validated_model_preference(
        {
            "action": "UPSERT", "category": "DIETARY_RESTRICTION", "value": "花生",
            "confidence": 0.96, "evidence": "我对花生过敏",
        },
        message,
    )
    budget = agent_router._validated_model_preference(
        {
            "action": "UPSERT", "category": "BUDGET", "value": "35", "confidence": 0.92,
            "evidence": "人均预算不超过 35 元",
        },
        message,
    )

    assert allergy and allergy["source"] == "LLM"
    assert budget and budget["value"] == "35元"


def test_model_preference_candidate_rejects_third_party_and_invalid_budget() -> None:
    third_party = agent_router._validated_model_preference(
        {
            "action": "UPSERT", "category": "FOOD_PREFERENCE", "value": "辣",
            "confidence": 0.99, "evidence": "我朋友喜欢吃辣",
        },
        "我朋友喜欢吃辣",
    )
    invalid_budget = agent_router._validated_model_preference(
        {
            "action": "UPSERT", "category": "BUDGET", "value": "10000元",
            "confidence": 0.99, "evidence": "我的预算是 10000 元",
        },
        "我的预算是 10000 元",
    )

    assert third_party is None
    assert invalid_budget is None


def test_model_preference_candidates_return_none_for_invalid_json(monkeypatch) -> None:
    monkeypatch.setattr(agent_router.settings, "agent_memory_preference_extraction_enabled", True)
    monkeypatch.setattr(agent_router.settings, "agent_ai_enabled", True)
    monkeypatch.setattr(agent_router.settings, "deepseek_api_key", "test-key")
    monkeypatch.setattr(agent_router.OpenAICompatibleToolModel, "complete_text", lambda *args, **kwargs: "not json")

    assert agent_router._model_preference_candidates("我不吃香菜") is None
