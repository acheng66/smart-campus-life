"""Agent Harness：注册只读工具、校验模型参数并记录执行轨迹。

The harness owns generic concerns only: model adaptation, explicit tool
registration, argument validation and safe execution telemetry.  Campus
business rules stay in their normal service/router functions and are exposed
through adapters registered by the application.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator

import httpx

from app.core.http_client import model_http_client


@dataclass(frozen=True)
class ToolContext:
    """Request-scoped dependencies supplied to a registered tool."""

    user_id: int
    db: Any
    message: str = ""
    conversation_context: str = "无"
    x: float | None = None
    y: float | None = None


ToolHandler = Callable[[ToolContext, dict[str, Any]], dict[str, Any]]


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    parameters: dict[str, Any]
    handler: ToolHandler
    read_only: bool = True
    model_visible: bool = True

    def openai_definition(self) -> dict[str, Any]:
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters,
            },
        }


@dataclass
class ToolExecution:
    name: str
    arguments: dict[str, Any]
    status: str
    result: dict[str, Any]

    def trace_value(self) -> dict[str, Any]:
        """Keep traces useful without persisting full user-specific results."""
        preview = json.dumps(self.result, ensure_ascii=False, default=str)
        return {
            "name": self.name,
            "arguments": self.arguments,
            "status": self.status,
            "resultPreview": preview[:500],
        }


class ToolRegistry:
    """An allowlist of application tools; unknown calls are never dispatched."""

    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}

    def register(self, spec: ToolSpec) -> None:
        if spec.name in self._tools:
            raise ValueError(f"工具已注册: {spec.name}")
        self._tools[spec.name] = spec

    def catalog(self) -> list[dict[str, Any]]:
        return [
            {
                "name": spec.name,
                "description": spec.description,
                "readOnly": spec.read_only,
                "modelVisible": spec.model_visible,
                "parameters": spec.parameters,
            }
            for spec in self._tools.values()
        ]

    def model_definitions(self) -> list[dict[str, Any]]:
        return [spec.openai_definition() for spec in self._tools.values() if spec.model_visible and spec.read_only]

    @staticmethod
    def _validate(spec: ToolSpec, arguments: dict[str, Any]) -> str | None:
        if not isinstance(arguments, dict):
            return "工具参数必须是对象"
        schema = spec.parameters
        properties = schema.get("properties", {})
        required = schema.get("required", [])
        for key in required:
            if key not in arguments:
                return f"缺少参数: {key}"
        unknown = set(arguments) - set(properties)
        if unknown:
            return f"不支持的参数: {', '.join(sorted(unknown))}"
        type_map = {"string": str, "integer": int, "number": (int, float), "boolean": bool}
        for key, value in arguments.items():
            expected = properties.get(key, {}).get("type")
            python_type = type_map.get(expected)
            if python_type and (not isinstance(value, python_type) or isinstance(value, bool) and expected != "boolean"):
                return f"参数 {key} 类型不正确"
        return None

    def execute(self, name: str, arguments: dict[str, Any], context: ToolContext) -> ToolExecution:
        spec = self._tools.get(name)
        if spec is None:
            return ToolExecution(name, arguments if isinstance(arguments, dict) else {}, "rejected", {"error": "工具未注册"})
        if not spec.read_only:
            return ToolExecution(name, arguments, "rejected", {"error": "Harness 禁止模型直接调用写工具"})
        if error := self._validate(spec, arguments):
            return ToolExecution(name, arguments, "rejected", {"error": error})
        try:
            return ToolExecution(name, arguments, "ok", spec.handler(context, arguments))
        except (KeyError, TypeError, ValueError) as error:
            return ToolExecution(name, arguments, "rejected", {"error": f"工具参数无效: {error}"})
        except Exception:
            # The detailed exception stays in server logs.  Models receive no
            # infrastructure details and will continue with grounded facts.
            return ToolExecution(name, arguments, "failed", {"error": "工具暂不可用"})


@dataclass
class ModelRun:
    answer: str
    tool_executions: list[ToolExecution] = field(default_factory=list)
    model_provider: str = "deterministic"
    fallback_used: bool = False


class OpenAICompatibleToolModel:
    """Adapter for any Chat Completions provider with OpenAI tool-call shape."""

    def __init__(self, *, base_url: str, api_key: str, model: str, enabled: bool) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.enabled = enabled

    @property
    def available(self) -> bool:
        return self.enabled and bool(self.api_key)

    def complete_text(self, prompt: str, temperature: float = 0.2, timeout: float = 15.0) -> str | None:
        """Single text-completion entrypoint for non-tool wording refinement."""
        if not self.available:
            return None
        try:
            response = model_http_client().post(
                f"{self.base_url}/chat/completions",
                headers={"Authorization": f"Bearer {self.api_key}"},
                json={"model": self.model, "temperature": temperature, "messages": [{"role": "user", "content": prompt}]},
                timeout=timeout,
            )
            response.raise_for_status()
            return str(response.json()["choices"][0]["message"]["content"] or "").strip() or None
        except (httpx.HTTPError, KeyError, IndexError, TypeError, ValueError):
            return None

    def stream_text(self, prompt: str, temperature: float = 0.1, timeout: float = 20.0) -> Iterator[str]:
        """Yield OpenAI-compatible Chat Completions deltas as the provider emits them."""
        if not self.available:
            return
        try:
            with model_http_client().stream(
                "POST",
                f"{self.base_url}/chat/completions",
                headers={"Authorization": f"Bearer {self.api_key}"},
                json={
                    "model": self.model,
                    "temperature": temperature,
                    "stream": True,
                    "messages": [{"role": "user", "content": prompt}],
                },
                timeout=timeout,
            ) as response:
                response.raise_for_status()
                for line in response.iter_lines():
                    if not line or not line.startswith("data:"):
                        continue
                    payload = line[5:].strip()
                    if payload == "[DONE]":
                        break
                    data = json.loads(payload)
                    delta = data["choices"][0].get("delta", {}).get("content")
                    if delta:
                        yield str(delta)
        except (httpx.HTTPError, KeyError, IndexError, TypeError, ValueError, json.JSONDecodeError):
            return

    def run(
        self,
        *,
        system: str,
        message: str,
        fallback: str,
        registry: ToolRegistry,
        context: ToolContext,
        max_turns: int = 4,
        before_tool_execution: Callable[[list[str]], None] | None = None,
    ) -> ModelRun:
        """运行最多四轮“模型规划—工具结果回传”，并返回统一执行轨迹。

        before_tool_execution 是工作流的关键边界：模型生成 tool_calls 后先
        上报计划和解析意图，回调完成后才允许 Registry 执行工具。
        """
        if not self.available:
            # 没有启用模型或缺少 Key 时不发网络请求，由上层进入确定性链路。
            return ModelRun(fallback, fallback_used=True)
        messages: list[dict[str, Any]] = [{"role": "system", "content": system}, {"role": "user", "content": message}]
        executed: list[ToolExecution] = []
        try:
            for _ in range(max_turns):
                # 每轮都把已注册的只读 Tool Schema 交给模型，由模型自主规划。
                response = model_http_client().post(
                    f"{self.base_url}/chat/completions",
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    json={
                        "model": self.model,
                        "temperature": 0.1,
                        "messages": messages,
                        "tools": registry.model_definitions(),
                        "tool_choice": "auto",
                    },
                    timeout=20.0,
                )
                response.raise_for_status()
                choice = response.json()["choices"][0]["message"]
                tool_calls = choice.get("tool_calls") or []
                if not tool_calls:
                    # 没有新工具计划表示模型结束本轮；文字不满足基本约束时使用兜底答案。
                    answer = str(choice.get("content") or "").strip()
                    if answer and len(answer) <= 180 and not any(
                        phrase in answer for phrase in ("已经领取成功", "下单成功", "已为你领取")
                    ):
                        return ModelRun(answer.replace("#", "").replace("*", "").strip(), executed, "openai-compatible")
                    return ModelRun(fallback, executed, "openai-compatible", True)
                messages.append({"role": "assistant", "content": choice.get("content") or "", "tool_calls": tool_calls})
                if before_tool_execution is not None:
                    # 必须先通知工作流进入 INTENTS_RESOLVED，再执行下面的 handler。
                    before_tool_execution([
                        str(call.get("function", {}).get("name", ""))
                        for call in tool_calls
                    ])
                for call in tool_calls:
                    name = str(call.get("function", {}).get("name", ""))
                    try:
                        # 参数解析失败时交给 Registry 以缺参形式拒绝，并保留可诊断轨迹。
                        arguments = json.loads(call.get("function", {}).get("arguments") or "{}")
                    except (TypeError, ValueError, json.JSONDecodeError):
                        arguments = {}
                    # Registry 统一校验工具白名单、只读权限、必填字段和参数类型。
                    execution = registry.execute(name, arguments, context)
                    executed.append(execution)
                    # 将受控工具结果回传给模型，供下一轮规划或结束回答。
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": call.get("id", ""),
                            "content": json.dumps(execution.result, ensure_ascii=False),
                        }
                    )
        except (httpx.HTTPError, KeyError, IndexError, TypeError, ValueError):
            return ModelRun(fallback, executed, "openai-compatible", True)
        return ModelRun(fallback, executed, "openai-compatible", True)
