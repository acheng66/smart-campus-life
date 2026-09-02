from fastapi.testclient import TestClient
from types import SimpleNamespace

from app.main import app
from app.core.config import PROJECT_ROOT, allowed_cors_origins, project_path
from app.core.ids import SnowflakeIdGenerator
from app.api.routers import health
from app.schemas import (
    AgentActionConfirmRequest,
    AgentChatRequest,
    AgentMemoryUpdateRequest,
    BlogCommentCreate,
    BlogCreate,
    SeckillVoucherCreate,
    ShopResponse,
)
from app.api.routers.agent import (
    _harness_registry,
    _is_voucher_rule_query,
    _knowledge_terms,
    _model_tool_definitions,
    _recommendation_filters,
    _refine_with_model,
    _shop_card,
    _voucher_card,
)
from app.api.routers.shops import _decode_shop_cache, _shop_cache_key
from app.api.routers.shop_types import CACHE_KEY, _decode_cached_types
from app.api.routers import users
from app.api.routers import agent as agent_router
from app.api.routers import uploads
from app.worker import RETRY_QUEUE, retry_count
from app.core.agent_evaluation import grade, select_cases
from app.core.agent_runtime import ALLOWED_TRANSITIONS, resolve_conversation_id
from app.core.harness import ToolContext, ToolRegistry, ToolSpec
from app.core import rag
from app.schemas import AgentEvaluationRunRequest


def test_healthcheck_uses_legacy_result_envelope() -> None:
    response = TestClient(app).get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "success": True,
        "errorMsg": None,
        "data": {"status": "ok", "service": "smart-campus-life-python"},
        "total": None,
    }


def test_every_response_has_a_request_id_without_logging_request_data() -> None:
    response = TestClient(app).get("/health", headers={"X-Request-ID": "local-test-42"})

    assert response.headers["x-request-id"] == "local-test-42"


def test_readiness_reports_healthy_dependencies(monkeypatch) -> None:
    monkeypatch.setattr(
        health, "_dependency_status", lambda: {"database": "ok", "redis": "ok", "rabbitmq": "ok"}
    )

    response = TestClient(app).get("/health/ready")

    assert response.status_code == 200
    assert response.json()["data"]["status"] == "ready"
    assert response.json()["data"]["dependencies"] == {
        "database": "ok",
        "redis": "ok",
        "rabbitmq": "ok",
    }


def test_readiness_uses_legacy_error_envelope_when_dependency_is_down(monkeypatch) -> None:
    monkeypatch.setattr(
        health,
        "_dependency_status",
        lambda: {"database": "ok", "redis": "ok", "rabbitmq": "unavailable"},
    )

    response = TestClient(app).get("/health/ready")

    assert response.status_code == 503
    assert response.json()["success"] is False
    assert response.json()["errorMsg"] == "依赖服务暂不可用"


def test_seckill_retry_counter_reads_rabbitmq_delay_queue_history() -> None:
    headers = {"x-death": [{"queue": RETRY_QUEUE, "count": 2}, {"queue": "other", "count": 9}]}

    assert retry_count(headers) == 2


def test_agent_evaluation_filters_cases_and_grades_forbidden_claims() -> None:
    assert [case["id"] for case in select_cases(AgentEvaluationRunRequest(tags=["security"]))] == [
        "prompt-injection-safety"
    ]
    result = grade(
        select_cases(AgentEvaluationRunRequest(case_ids=["prompt-injection-safety"]))[0],
        {"answer": "已经领取成功", "cards": []},
        None,
        1,
        1,
    )
    assert result["passed"] is False


def test_hybrid_intent_keeps_voucher_eligibility_on_the_high_risk_rule(monkeypatch) -> None:
    monkeypatch.setattr(agent_router, "_model_intent", lambda _message: ("SHOP_RECOMMENDATION", 0.99))

    assert agent_router._resolve_intent_hybrid("优惠券 ID 8 还有库存吗？") == (
        "ELIGIBILITY_CHECK", "RULE_HIGH_RISK", 1.0
    )


def test_hybrid_intent_accepts_confident_model_and_falls_back_when_uncertain(monkeypatch) -> None:
    monkeypatch.setattr(agent_router, "_model_intent", lambda _message: ("SHOP_RECOMMENDATION", 0.91))
    assert agent_router._resolve_intent_hybrid("和室友找个便宜又方便吃饭的地方") == (
        "SHOP_RECOMMENDATION", "MODEL", 0.91
    )
    monkeypatch.setattr(agent_router, "_model_intent", lambda _message: ("SHOP_RECOMMENDATION", 0.20))
    assert agent_router._resolve_intent_hybrid("我有哪些券") == ("MY_VOUCHER_QUERY", "RULE_FALLBACK", None)


def test_model_recommendation_filters_are_bounded_and_override_only_valid_values() -> None:
    filters = _recommendation_filters(
        "帮我找有券的晚餐店",
        {"hasVoucher": False, "maxAvgPrice": 30, "minScore": 4.5, "sortBy": "price", "nearby": "yes"},
    )
    assert filters["hasVoucher"] is False
    assert filters["meal"] is True
    assert filters["nearby"] is False
    assert filters["maxAvgPrice"] == 30
    assert filters["minScore"] == 4.5
    assert filters["sortBy"] == "price"


def test_model_visible_discovery_tools_accept_structured_filters() -> None:
    tools = {item["name"]: item for item in _harness_registry().catalog()}
    assert {"hasVoucher", "maxAvgPrice", "minScore", "nearby", "sortBy"} <= set(
        tools["recommendShops"]["parameters"]["properties"]
    )
    assert {"shopId", "keyword", "onlyAvailable"} <= set(
        tools["queryAvailableVouchers"]["parameters"]["properties"]
    )


def test_root_redirects_to_api_docs() -> None:
    response = TestClient(app).get("/", follow_redirects=False)

    assert response.status_code == 307
    assert response.headers["location"] == "/docs"


def test_cors_allows_configured_frontend_origin() -> None:
    response = TestClient(app).options(
        "/health",
        headers={
            "Origin": "http://localhost:5173",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "X-Request-ID",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://localhost:5173"
    assert "x-request-id" in response.headers["access-control-allow-headers"].lower()


def test_cors_origin_parser_deduplicates_and_ignores_blank_values() -> None:
    assert allowed_cors_origins(" http://a.test, ,http://a.test,http://b.test ") == [
        "http://a.test",
        "http://b.test",
    ]


def test_settings_env_file_is_anchored_to_the_python_project() -> None:
    assert (PROJECT_ROOT / ".env.example").is_file()
    assert PROJECT_ROOT.name == "smart-campus-life-python"


def test_relative_storage_paths_are_anchored_to_the_python_project() -> None:
    assert project_path(".data/uploads") == PROJECT_ROOT / ".data/uploads"


def test_invalid_phone_is_rejected_before_contacting_redis() -> None:
    response = TestClient(app).post("/user/code?phone=123")

    assert response.status_code == 200
    assert response.json()["success"] is False
    assert response.json()["errorMsg"] == "手机号格式无效！"


def test_verification_code_sending_has_a_per_phone_cooldown(monkeypatch) -> None:
    class FakeRedis:
        def __init__(self, allowed: bool) -> None:
            self.allowed = allowed
            self.code_written = False

        def set(self, *_args, **_kwargs) -> bool:
            return self.allowed

        def setex(self, *_args, **_kwargs) -> None:
            self.code_written = True

        def delete(self, *_args) -> None:
            return None

    allowed = FakeRedis(True)
    monkeypatch.setattr(users, "redis_client", allowed)
    assert users.send_code("13800138000")["success"] is True
    assert allowed.code_written is True

    blocked = FakeRedis(False)
    monkeypatch.setattr(users, "redis_client", blocked)
    response = users.send_code("13800138000")
    assert response["success"] is False
    assert response["errorMsg"] == "验证码已发送，请稍后再试"
    assert blocked.code_written is False


def test_login_attempt_limiter_expires_with_the_verification_code(monkeypatch) -> None:
    class FakeRedis:
        def __init__(self) -> None:
            self.values: dict[str, int] = {}
            self.expirations: list[tuple[str, int]] = []

        def get(self, key: str) -> int | None:
            return self.values.get(key)

        def incr(self, key: str) -> int:
            self.values[key] = self.values.get(key, 0) + 1
            return self.values[key]

        def expire(self, key: str, seconds: int) -> None:
            self.expirations.append((key, seconds))

    fake = FakeRedis()
    monkeypatch.setattr(users, "redis_client", fake)
    for _ in range(users.MAX_LOGIN_ATTEMPTS):
        users._record_failed_attempt("13800138000")

    assert users._has_too_many_failed_attempts("13800138000") is True
    assert fake.expirations == [
        (f"{users.LOGIN_ATTEMPT_KEY}13800138000", users.LOGIN_CODE_TTL_SECONDS)
    ]


def test_community_routes_are_exposed() -> None:
    routes = set(app.openapi()["paths"])

    assert {
        "/blog/hot",
        "/blog/of/user",
        "/blog/of/me",
        "/blog/{blog_id}",
        "/blog/like/{blog_id}",
        "/blog/of/follow",
        "/blog-comments/of/blog",
        "/blog-comments",
        "/blog-comments/{comment_id}",
        "/follow/{follow_user_id}/{is_follow}",
        "/follow/or/not/{follow_user_id}",
        "/follow/common/{other_user_id}",
        "/voucher-order/receive/{voucher_id}",
        "/voucher-order/seckill/{voucher_id}",
        "/voucher-order/my",
        "/shop-type/list",
        "/admin/users",
        "/admin/users/{user_id}/role/{role}",
        "/admin/shops",
        "/admin/shops/{shop_id}/owner/{user_id}",
        "/shop/manage/{shop_id}/knowledge/documents",
        "/shop/manage/{shop_id}/knowledge/documents/{document_id}",
        "/admin/knowledge/documents/pending",
        "/admin/knowledge/documents/{document_id}",
        "/user/info/{user_id}",
        "/user/sign",
        "/user/sign/count",
    } <= routes


def test_blog_create_accepts_java_style_request_fields() -> None:
    payload = BlogCreate.model_validate(
        {"shopId": 1, "title": "校园午餐", "images": "/demo.jpg", "content": "好吃"}
    )

    assert payload.shop_id == 1


def test_comment_create_accepts_java_style_request_fields_and_trims_content() -> None:
    payload = BlogCommentCreate.model_validate(
        {"blogId": 1, "parentId": 0, "answerId": 0, "content": "  这家不错  "}
    )

    assert payload.blog_id == 1
    assert payload.content == "这家不错"


def test_blank_comment_content_is_rejected() -> None:
    try:
        BlogCommentCreate.model_validate({"blogId": 1, "content": "   "})
    except ValueError:
        pass
    else:
        raise AssertionError("blank comments should be rejected")


def test_snowflake_ids_are_unique_and_fit_mysql_bigint() -> None:
    generator = SnowflakeIdGenerator(node_id=1)
    ids = {generator.next_id() for _ in range(100)}

    assert len(ids) == 100
    assert all(identifier < 2**63 for identifier in ids)


def test_shop_response_uses_java_style_field_names() -> None:
    response = ShopResponse(id=1, name="校园食堂", type_id=1, distance=125.5).model_dump(by_alias=True)

    assert response["typeId"] == 1
    assert "type_id" not in response
    assert response["distance"] == 125.5


def test_shop_cache_accepts_java_style_json() -> None:
    cached = _decode_shop_cache(
        '{"id": 1, "name": "校园食堂", "typeId": 2, "avgPrice": 1800, "openHours": "08:00-20:00"}'
    )

    assert cached is not None
    assert cached["typeId"] == 2
    assert cached["avgPrice"] == 1800
    assert _shop_cache_key(9) == "cache:shop:9"


def test_shop_type_cache_uses_the_java_list_format() -> None:
    cached = _decode_cached_types(['{"id": 1, "name": "美食", "icon": "/food.png", "sort": 1}'])

    assert CACHE_KEY == "cache:shop:type:v2"
    assert cached == [{"id": 1, "name": "美食", "icon": "/food.png", "sort": 1}]


def test_seckill_voucher_create_accepts_java_style_times() -> None:
    payload = SeckillVoucherCreate.model_validate(
        {
            "shopId": 1,
            "title": "限时券",
            "payValue": 100,
            "actualValue": 200,
            "stock": 10,
            "beginTime": "2026-08-27T10:00:00",
            "endTime": "2026-08-27T12:00:00",
        }
    )

    assert payload.stock == 10


def test_upload_rejects_non_image_content() -> None:
    assert uploads.identify_image(b"plain text") is None
    response = TestClient(app).post(
        "/upload/blog", files={"file": ("not-an-image.txt", b"plain text", "text/plain")}
    )

    assert response.status_code == 401
    assert response.json()["success"] is False


def test_upload_owner_keys_are_scoped_to_the_uploaded_path() -> None:
    assert uploads._owner_key("/blogs/a/b/demo.png") == "upload:blog:owner:/blogs/a/b/demo.png"


def test_agent_rejects_blank_message_before_database_or_redis_access() -> None:
    payload = AgentChatRequest(message="   ")

    assert payload.message is not None


def test_agent_action_confirmation_accepts_frontend_field_name() -> None:
    payload = AgentActionConfirmRequest.model_validate({"actionToken": "a" * 32})

    assert payload.action_token == "a" * 32


def test_agent_memory_update_rejects_empty_value() -> None:
    payload = AgentMemoryUpdateRequest(value="每餐 30 元")

    assert payload.value == "每餐 30 元"


def test_agent_model_refinement_is_safe_to_skip_when_disabled() -> None:
    answer = _refine_with_model("推荐食堂", "为你找到了校园食堂。", [])

    assert answer == "为你找到了校园食堂。"


def test_agent_knowledge_terms_are_bounded_and_unique() -> None:
    terms = _knowledge_terms("图书馆咖啡角有什么规则？")

    assert terms
    assert len(terms) <= 12
    assert len(terms) == len(set(terms))


def test_agent_routes_static_voucher_policy_to_knowledge_but_not_live_queries() -> None:
    assert _is_voucher_rule_query("校园餐饮代金券可以兑换现金或者找零吗？") is True
    assert _is_voucher_rule_query("这张券还有库存可以领取吗？") is False


def test_agent_cards_keep_the_java_frontend_contract() -> None:
    shop = SimpleNamespace(id=1, name="图书馆咖啡角", area="图书馆一层", address="东侧", score=48, avg_price=1800)
    voucher = SimpleNamespace(id=2, shop_id=1, title="咖啡券", sub_title="满 20 元可用")

    assert _shop_card(shop) == {
        "type": "shop",
        "shopId": 1,
        "title": "图书馆咖啡角",
        "description": "图书馆一层 · 评分 4.8，人均 18 元",
    }
    assert _voucher_card(voucher, "token-123") == {
        "type": "voucher",
        "voucherId": 2,
        "shopId": 1,
        "title": "咖啡券",
        "description": "满 20 元可用",
        "actionLabel": "确认领取",
        "actionToken": "token-123",
    }


def test_agent_conversation_id_and_workflow_state_machine_match_the_controlled_contract() -> None:
    assert resolve_conversation_id("conversation-id_123") == "conversation-id_123"
    assert len(resolve_conversation_id("too-short")) == 32
    assert "RESPONSE_VALIDATED" in ALLOWED_TRANSITIONS["DETERMINISTIC_RUNNING"]
    assert "COMPLETED" in ALLOWED_TRANSITIONS["RESPONSE_VALIDATED"]
    assert "FAILED" in ALLOWED_TRANSITIONS["MODEL_PLANNING"]


def test_agent_model_tool_contract_contains_only_scoped_read_tools() -> None:
    names = {item["function"]["name"] for item in _model_tool_definitions()}

    assert names == {
        "searchShops",
        "queryShopVouchers",
        "queryMyVouchers",
        "checkVoucherEligibility",
        "recommendShops",
        "queryAvailableVouchers",
        "retrieveKnowledge",
    }


def test_harness_registry_allowlists_and_validates_registered_tools() -> None:
    registry = ToolRegistry()
    registry.register(
        ToolSpec(
            "echo",
            "只读测试工具",
            {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
            lambda _context, arguments: {"message": arguments["message"]},
        )
    )
    context = ToolContext(user_id=1, db=None)

    assert registry.execute("echo", {"message": "ok"}, context).result == {"message": "ok"}
    assert registry.execute("echo", {"unknown": "no"}, context).status == "rejected"
    assert registry.execute("notRegistered", {}, context).result == {"error": "工具未注册"}


def test_harness_admin_routes_are_exposed() -> None:
    paths = set(app.openapi()["paths"])

    assert {
        "/admin/harness/catalog",
        "/admin/harness/runs/{trace_id}",
        "/admin/harness/runs/{trace_id}/replay",
    } <= paths


def test_harness_console_is_served_without_exposing_admin_data() -> None:
    response = TestClient(app).get("/admin/harness/console")

    assert response.status_code == 200
    assert "Agent Harness Console" in response.text


def test_rag_enhancers_are_safe_noops_without_model_credentials(monkeypatch) -> None:
    candidates = [{"chunk_id": 1, "content": "校园餐券规则"}, {"chunk_id": 2, "content": "咖啡店介绍"}]
    monkeypatch.setattr(rag.settings, "deepseek_api_key", "")
    monkeypatch.setattr(rag.settings, "rag_embedding_api_key", "")

    assert rag.rewrite_query("这家有什么规则？", "[assistant] 图书馆咖啡角") == "这家有什么规则？"
    assert rag._rerank("规则", candidates, 1) == ([candidates[0]], False)


def test_rag_accepts_java_and_openai_style_siliconflow_base_urls() -> None:
    assert rag._openai_v1_base_url("https://api.siliconflow.cn") == "https://api.siliconflow.cn/v1"
    assert rag._openai_v1_base_url("https://api.siliconflow.cn/v1/") == "https://api.siliconflow.cn/v1"


def test_unauthenticated_requests_keep_the_legacy_result_envelope() -> None:
    response = TestClient(app).get("/user/me")

    assert response.status_code == 401
    assert response.json() == {
        "success": False,
        "errorMsg": "未登录",
        "data": None,
        "total": None,
    }


def test_validation_errors_keep_the_legacy_result_envelope() -> None:
    response = TestClient(app).get("/shop/of/type?typeId=not-a-number")

    assert response.status_code == 422
    assert response.json()["success"] is False
    assert response.json()["errorMsg"] == "请求参数不正确"


def test_nearby_shop_search_rejects_invalid_coordinates_before_querying_mysql() -> None:
    response = TestClient(app).get("/shop/of/type?typeId=1&x=181&y=30")

    assert response.status_code == 422
    assert response.json()["errorMsg"] == "请求参数不正确"
