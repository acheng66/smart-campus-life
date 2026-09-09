# Agent 工作流简历描述与面试讲解

这部分项目可以拆成 7 个能力理解：

1. Redis 持久化的 10 状态工作流；
2. `traceId` 全链路追踪；
3. Agent 规划后的前置意图解析；
4. Harness 工具注册、参数校验与执行轨迹；
5. 模型异常后的确定性降级；
6. 可信回答、业务卡片与 RAG 引用校验；
7. 基于线程和有界队列的实时 SSE 事件推送。

当前状态机负责记录和约束一次 Agent 查询。模型只能规划并调用注册的只读工具，订单创建和优惠券领取仍通过独立确认接口进入原有业务服务。

相关代码：

- 状态定义、Redis 快照和超时回收：`app/core/agent_runtime.py`
- Agent 主编排、意图映射和 SSE：`app/api/routers/agent.py`
- Tool Registry、模型循环和执行前回调：`app/core/harness.py`
- 服务启动时的过期工作流回收：`app/main.py`

## 一、简历怎么写

推荐版本：

> 设计 Redis 持久化的 10 状态 Agent 工作流，为每次查询生成 traceId；模型基于会话上下文自主规划 7 个只读业务工具，并在工具执行前由 Harness 回调解析多意图、校验工具权限及参数，记录计划工具、成功调用、RAG 命中、可信卡片和阶段耗时；模型超时或未成功调用工具时自动进入确定性查询链路，并通过 SSE 实时推送状态、分段回答和业务卡片。

更短的版本：

> 构建 Redis 支持的 10 状态 Agent 工作流，打通 traceId、前置多意图解析、只读 Tool Harness、确定性降级与实时 SSE，支持工具级审计、阶段耗时统计、异常收口及超时工作流回收。

这两种写法都符合当前代码。不要再描述成“高风险规则先做意图分类”或“LLM 先输出 intent JSON”，这些逻辑已经删除。

## 二、为什么需要工作流

一次校园 Agent 请求会经过上下文加载、模型规划、工具执行、数据校验和结果推送。任何环节都可能失败。如果只写成一个没有状态记录的大函数，接口报错后很难区分模型超时、参数错误、工具异常、RAG 未命中还是响应生成失败。

状态机提供四项能力：

- 可观测：通过 `traceId` 查看请求当前执行到哪个阶段；
- 可约束：每次转换必须符合 `ALLOWED_TRANSITIONS`；
- 可诊断：同时保存状态事件、阶段耗时、模型适配器和工具轨迹；
- 可收口：运行异常立即标记 `FAILED`，服务重启时回收长期未推进的工作流。

真正驱动状态流转的是 `_run_chat()` 中的普通 Python 控制流。`progress()` 调用 `transition_workflow()`，后者只负责校验转换、累计耗时并保存 Redis 快照。Redis 不决定下一步，模型也不能直接修改状态。

可以这样记忆：

```text
_run_chat()  = 驱动者，按照执行结果决定下一状态
progress()   = 状态切换入口，同时向 SSE 发布状态
transition() = 校验转换、累计耗时、保存快照
Redis        = 保存当前状态和完整执行轨迹
LLM          = 根据问题和上下文生成工具调用计划
Harness      = 在工具执行前上报计划，并校验和执行工具
```

## 三、当前 10 个状态

状态全集如下。并非每次请求都会经过全部状态。

1. `CREATED`
2. `CONTEXT_LOADING`
3. `CONTEXT_READY`
4. `MODEL_PLANNING`
5. `INTENTS_RESOLVED`
6. `TOOLS_EXECUTED`
7. `DETERMINISTIC_RUNNING`
8. `RESPONSE_VALIDATED`
9. `COMPLETED`
10. `FAILED`

### 1. CREATED

请求进入 Agent 主链路后创建。此时会生成或确定：

- `traceId`：标识本次 Agent 执行；
- `conversationId`：标识连续会话；
- `userId`；
- 最多保存 300 字的用户问题；
- 创建时间、更新时间和初始转换事件。

初始事件示例：

```json
{
  "from": null,
  "to": "CREATED",
  "event": "WORKFLOW_CREATED",
  "detail": "请求已进入 Agent 主链路"
}
```

### 2. CONTEXT_LOADING

系统开始组装 Agent 上下文，可能包括：

- Redis 最近 16 条会话消息；
- PostgreSQL 中的滚动摘要和最近原始消息；
- 用户长期偏好和语义相关历史；
- 本次请求携带的坐标 `x/y`。

### 3. CONTEXT_READY

上下文已经准备完成，可以选择 AI 工具规划或确定性查询。

历史上下文可以辅助理解“这家店”“那张券”和用户预算、忌口等信息，但不能作为实时库存、价格、资格或活动状态的最终事实。这些信息必须重新调用业务工具查询。

### 4. MODEL_PLANNING

当 `AGENT_AI_ENABLED=true` 且配置模型 API Key，并且本次不是强制确定性回放时进入该状态。

模型一次收到：

- 系统约束；
- 当前用户问题；
- 会话和偏好上下文；
- 全部 7 个只读 Tool Schema。

模型自主决定调用一个或多个工具，例如：

```json
[
  {
    "name": "recommendShops",
    "arguments": {
      "nearby": true,
      "meal": true,
      "hasVoucher": true,
      "minScore": 4.5
    }
  },
  {
    "name": "queryAvailableVouchers",
    "arguments": {
      "onlyAvailable": true
    }
  }
]
```

项目不再使用单独的关键词/LLM 意图分类器。意图来自 Agent 已经生成的工具计划，因此不会为意图识别额外调用一次模型。

### 5. INTENTS_RESOLVED

模型返回 `tool_calls` 后、Registry 执行工具前，Harness 触发 `before_tool_execution` 回调。主工作流根据计划工具生成一个或多个意图。

当前映射如下：

| 计划工具 | 意图 |
|---|---|
| `searchShops` | `SHOP_SEARCH` |
| `recommendShops` | `SHOP_RECOMMENDATION` |
| `queryShopVouchers` | `SHOP_VOUCHER_QUERY` |
| `queryAvailableVouchers` | `AVAILABLE_VOUCHER_QUERY` |
| `queryMyVouchers` | `MY_VOUCHER_QUERY` |
| `checkVoucherEligibility` | `VOUCHER_ELIGIBILITY` |
| `retrieveKnowledge` | `KNOWLEDGE_QUERY` |

一次请求可以包含多个意图，并按工具首次出现顺序去重：

```json
{
  "resolvedIntents": [
    "SHOP_RECOMMENDATION",
    "AVAILABLE_VOUCHER_QUERY"
  ],
  "plannedToolCalls": [
    "recommendShops",
    "queryAvailableVouchers"
  ]
}
```

这一步位于工具执行前，但不会反过来限制 Agent 选择工具。未知工具不会生成意图，随后仍会被 Registry 拒绝。

需要区分三个字段：

- `plannedToolCalls`：Agent 或确定性链路准备调用的已知工具；
- `resolvedIntents`：根据计划工具映射出的业务意图；
- `toolCalls`：最终成功执行的工具。

因此，即使一个计划因为参数错误被拒绝，也可以通过计划与成功调用的差异进行诊断。

### 6. TOOLS_EXECUTED

表示至少一个计划工具已经完成受控执行。

执行顺序如下：

```text
模型生成 tool_calls
→ Harness 在执行前上报工具计划
→ 工作流进入 INTENTS_RESOLVED
→ Registry 检查工具是否注册
→ 检查 read_only 权限
→ 校验必填参数、未知参数和参数类型
→ 调用后端 handler
→ 记录执行状态和结果预览
→ 工作流进入 TOOLS_EXECUTED
```

单条 Harness 轨迹示例：

```json
{
  "name": "recommendShops",
  "arguments": {
    "nearby": true,
    "hasVoucher": true
  },
  "status": "ok",
  "resultPreview": "{\"answer\":\"...\",\"cards\":[...]}"
}
```

工具执行状态：

- `ok`：参数合法且 handler 成功执行；
- `rejected`：工具未注册、非只读、参数缺失、类型错误或 handler 参数非法；
- `failed`：工具内部或依赖服务发生异常。

`resultPreview` 最多保存 500 字，既保留排障信息，也避免无限制保存完整业务结果。

### 7. DETERMINISTIC_RUNNING

以下情况会进入确定性路径：

- Agent AI 未启用；
- 没有配置模型 API Key；
- 管理员选择默认的只读确定性回放；
- 模型请求超时或返回非法结构；
- 模型在最多 4 轮工具循环内没有成功调用工具。

确定性路径会根据当前问题选择已有只读工具。它仍然遵循“先记录工具计划和意图，再执行工具”的顺序：

```text
DETERMINISTIC_RUNNING
→ INTENTS_RESOLVED
→ TOOLS_EXECUTED
→ RESPONSE_VALIDATED
```

例如：

```text
用户：优惠券 ID 3 还能不能领？
计划：checkVoucherEligibility(voucherId=3)
意图：VOUCHER_ELIGIBILITY
执行：查询券状态、用户领取记录和秒杀信息
```

如果用户询问资格但没有提供可确定的券 ID，系统仍会记录 `VOUCHER_ELIGIBILITY`，随后要求用户补充 ID；因为没有真正执行工具，该路径可以从 `INTENTS_RESOLVED` 直接进入 `RESPONSE_VALIDATED`。

高风险优惠券问题现在也允许 Agent 自主选择 `checkVoucherEligibility`。项目通过工具描述、系统提示和服务端查询保证事实可靠，不再通过前置规则强制绕过 Agent。

### 8. RESPONSE_VALIDATED

回答和卡片已经完成服务端整理。当前最终文字主要取自成功工具返回的 `answer` 或 `eligibility`，业务卡片只从成功工具结果中的以下字段提取：

- `cards`
- `shops`
- `vouchers`

系统要求卡片是包含合法 `type` 的对象，并使用以下业务身份去重：

- `type`
- `shopId`
- `voucherId`
- `chunkId`
- `orderId`

可信卡片类型包括：

- `shop`：商户卡片；
- `voucher`：可领取优惠券卡片；
- `my-voucher`：用户已领取优惠券卡片；
- `shop-knowledge`：带文档、版本、章节和页码引用的知识卡片。

模型不能通过 Harness 直接执行写操作。优惠券卡片可以携带一次性确认 Token，但写操作必须由用户调用 `/agent/actions/confirm` 明确确认，确认后仍复用原业务接口再次校验状态、库存和一人一券约束。

### 9. COMPLETED

成功完成时会：

- 合并最终 `executionTrace`；
- 记录 `COMPLETED` 和 `completedAt`；
- 累计 `RESPONSE_VALIDATED` 阶段耗时；
- 从 Redis 活跃工作流集合移除 `traceId`；
- 保存最终工作流快照；
- 通过 SSE 发送卡片与完成事件；
- 尝试追加会话消息、提取明确偏好并提交摘要任务。

会话持久化和记忆增强发生在主回答完成后，并且采用尽力而为策略。记忆服务异常不会把已经完成的实时查询重新变成失败。

### 10. FAILED

`_chat()` 是统一异常边界。`_run_chat()` 出现未处理异常时，会立即调用 `fail_workflow()`：

- 将状态改成 `FAILED`；
- 保存异常类型；
- 保存最多 200 字的安全错误信息；
- 记录失败事件与当前阶段耗时；
- 设置 `completedAt`；
- 从活跃集合移除；
- SSE 请求额外收到 `WORKFLOW_FAILED` 和安全错误事件。

如果服务进程意外终止、来不及进入异常边界，启动时的过期扫描会处理遗留工作流。

## 四、三条主要执行路径

### AI 正常路径

```text
CREATED
→ CONTEXT_LOADING
→ CONTEXT_READY
→ MODEL_PLANNING
→ INTENTS_RESOLVED
→ TOOLS_EXECUTED
→ RESPONSE_VALIDATED
→ COMPLETED
```

### 确定性路径

```text
CREATED
→ CONTEXT_LOADING
→ CONTEXT_READY
→ DETERMINISTIC_RUNNING
→ INTENTS_RESOLVED
→ TOOLS_EXECUTED
→ RESPONSE_VALIDATED
→ COMPLETED
```

### 模型失败后的降级路径

```text
MODEL_PLANNING
→ DETERMINISTIC_RUNNING
→ INTENTS_RESOLVED
→ TOOLS_EXECUTED
→ RESPONSE_VALIDATED
→ COMPLETED
```

任何非终态发生未处理异常都可以进入 `FAILED`。

## 五、模型能使用哪些工具

模型当前可以看到 7 个只读工具：

| 工具 | 作用 |
|---|---|
| `searchShops` | 按关键词、价格、评分、距离和有券条件搜索商户 |
| `recommendShops` | 根据用户条件推荐商户并生成卡片 |
| `queryShopVouchers` | 查询指定商户已上架优惠券 |
| `queryAvailableVouchers` | 查询当前可领取优惠券并生成确认卡片 |
| `queryMyVouchers` | 查询当前登录用户已经领取的优惠券 |
| `checkVoucherEligibility` | 查询指定券的领取记录、上架状态、活动时间和秒杀库存 |
| `retrieveKnowledge` | 检索已审核商家知识和规则资料 |

工具描述会告诉模型适用场景和参数要求。例如指定券的库存、资格、活动时间或能否使用，要求调用 `checkVoucherEligibility`，并且 `voucherId` 必须来自用户消息或会话上下文，不能猜测。

## 六、Redis 保存什么

### 单次工作流快照

```text
Key: agent:workflow:{traceId}
Type: String
TTL: 7 天
Value: 完整工作流 JSON
```

### 用户最近工作流

```text
Key: agent:workflows:{userId}
Type: List
最多保存: 50 个 traceId
TTL: 7 天
```

### 活跃工作流

```text
Key: agent:workflow:active
Type: Set
内容: 尚未进入 COMPLETED/FAILED 的 traceId
```

工作流进入终态后会从活跃集合移除。

最终快照主要字段示例：

```json
{
  "traceId": "601175534dfe4db288079d6f9bb2a54d",
  "userId": 1,
  "conversationId": "2f453ed21cfe461eb09540f081814fad",
  "question": "推荐附近评分高的店，再看看有什么券",
  "state": "COMPLETED",
  "mode": "AI",
  "resolvedIntents": [
    "SHOP_RECOMMENDATION",
    "AVAILABLE_VOUCHER_QUERY"
  ],
  "plannedToolCalls": [
    "recommendShops",
    "queryAvailableVouchers"
  ],
  "toolCalls": [
    "recommendShops",
    "queryAvailableVouchers"
  ],
  "presentationType": "VOUCHER",
  "candidateShopTitles": ["一食堂风味窗口"],
  "ragHitCount": 0,
  "fallback": false,
  "trustedCards": [],
  "stageDurationsMs": {
    "CREATED": 2,
    "CONTEXT_LOADING": 12,
    "CONTEXT_READY": 1,
    "MODEL_PLANNING": 680,
    "INTENTS_RESOLVED": 36,
    "TOOLS_EXECUTED": 1,
    "RESPONSE_VALIDATED": 2
  },
  "durationMs": 734,
  "harness": {
    "version": "1",
    "executionMode": "LIVE",
    "modelAdapter": "openai-compatible",
    "toolExecutions": []
  },
  "transitions": []
}
```

这里的数值只是格式示例，实际内容由本次请求产生。

`trustedCards` 会持久化后端返回的可信卡片快照，但会删除一次性 `actionToken`，并标记：

```json
{
  "actionRequiresFreshConfirmation": true
}
```

这样既保留排障所需的卡片信息，也不会把可执行的一次性凭证长期写进工作流。

## 七、traceId、conversationId 和 HTTP requestId

- `traceId`：一次 Agent 执行一个，每次提问都会变化；
- `conversationId`：一段连续对话共享，用于加载上下文；
- HTTP requestId：如果网关或中间件提供，用于追踪一次 HTTP 请求，不等于 Agent 执行标识。

关系示例：

```text
conversationId = c001
├── traceId = t001：推荐晚餐店
├── traceId = t002：第一家有什么券
└── traceId = t003：券 8 我能不能领
```

## 八、SSE 如何工作

流式接口：

```text
POST /agent/chat/stream
Content-Type: text/event-stream
X-Agent-Trace-Id: ...
X-Agent-Conversation-Id: ...
```

当前 SSE 是实时事件流。接口启动后台线程运行 `_chat()`，`progress()` 每次推动状态时会立即把状态放进容量为 64 的有界队列，HTTP 生成器同时消费队列并发送给前端。最多允许 8 个并发 Agent SSE 工作线程；队列长时间没有事件时，每 15 秒发送一次 keep-alive。

典型事件顺序：

```text
connected
metadata
status: CONTEXT_LOADING
status: CONTEXT_READY
status: MODEL_PLANNING
status: INTENTS_RESOLVED
status: TOOLS_EXECUTED
status: RESPONSE_VALIDATED
delta
cards
complete
```

模型失败时，中间会出现：

```text
status: DETERMINISTIC_RUNNING
status: INTENTS_RESOLVED
status: TOOLS_EXECUTED
```

`delta` 当前不是模型供应商的逐 Token 流。系统先得到经过服务端整理的最终回答，再按照最多 24 个字符切片并连续发送。状态事件是真正随工作流推进实时发出的，回答是经过校验后的字符分段流。

连接中断时会设置取消标记，生产线程停止继续向队列写入；队列满时生产者采用带超时的阻塞写入，形成背压。

## 九、阶段耗时怎么计算

每次状态转换时，系统用当前时间减去上一个状态的 `updatedAt`，把耗时累计到：

```json
{
  "stageDurationsMs": {
    "CONTEXT_LOADING": 12,
    "MODEL_PLANNING": 680,
    "INTENTS_RESOLVED": 36,
    "TOOLS_EXECUTED": 1
  }
}
```

整个请求的 `durationMs` 使用单调时钟 `perf_counter()` 计算。两者结合可以判断性能主要消耗在上下文加载、模型规划还是工具执行。

## 十、异常收口和超时恢复

普通运行异常由 `_chat()` 立即捕获并写成 `FAILED`。进程崩溃等无法执行异常处理的情况，通过启动恢复补偿：

```text
读取 agent:workflow:active
→ 加载每个工作流快照
→ 判断 updatedAt 是否超过 30 分钟
→ 标记 FAILED
→ 记录 STALE_WORKFLOW_RECOVERED
→ 从 active Set 移除
```

系统不会自动重放旧请求。旧请求依赖的优惠券库存、活动时间、用户资格和登录状态可能已经变化，自动重放会产生重复或过期操作。恢复策略是“终止旧工作流并保留诊断现场”，由用户重新发起查询。

当前回收在服务启动时执行，不是周期性后台扫描。

## 十一、一段完整的面试回答

> 我没有把校园 Agent 做成一次不可观测的模型调用，而是把每次查询建模为 Redis 持久化的 10 状态工作流，并生成唯一 traceId。请求先加载短期会话和长期记忆，再让模型基于全部 7 个只读工具自主生成调用计划。Harness 在工具真正执行前通过回调上报计划，后端据此解析一个或多个业务意图并进入 INTENTS_RESOLVED，随后 Registry 校验工具是否注册、是否只读以及参数是否合法，再执行后端查询。
>
> 执行轨迹会区分 plannedToolCalls、resolvedIntents 和实际成功的 toolCalls，同时记录每个工具的参数、状态、结果预览、RAG 卡片数量、脱敏后的可信卡片、阶段耗时和总耗时。模型没有配置、超时或者没有成功调用工具时，系统会进入确定性链路，但仍保持先记录计划和意图、再执行工具的顺序。
>
> 状态变化会通过有界队列实时推送到 SSE，回答经过服务端整理后分段发送。未处理异常会立即进入 FAILED；如果进程中断，服务启动时会把超过 30 分钟未推进的工作流标记失败并保留现场，但不会自动重放，从而避免旧请求重复执行。

## 十二、面试高频追问

### 1. 现在的意图识别是怎么做的？

意图不再由独立分类模型或前置关键词分类器生成。Agent 先根据用户问题、会话上下文和工具描述产生 `tool_calls`，Harness 在工具执行前回调，后端把已知工具名映射为一个或多个 `resolvedIntents`。

这种设计没有额外模型调用，同时支持多意图，并保证意图记录发生在工具执行之前。确定性降级路径使用同一套映射，所以两条执行路径的追踪结构一致。

### 2. 为什么意图识别不直接放在 Agent 规划之前？

因为 Agent 选择工具本身已经包含对用户目标的理解。再增加一次独立分类会产生重复模型调用，而且分类结果可能和真实工具计划不一致。当前系统在计划产生后、工具执行前记录意图，既能用于观察和后续策略控制，也不会干扰 Agent 自主规划。

### 3. `plannedToolCalls` 和 `toolCalls` 有什么区别？

`plannedToolCalls` 表示 Agent 准备调用的已知工具；`toolCalls` 只记录实际成功执行的工具。如果模型计划了资格查询，但缺少 `voucherId` 或参数类型错误，前者会出现对应工具，后者不会出现，Harness 轨迹则会记录 `rejected` 和失败原因。

### 4. 为什么既有 AI，又有确定性路径？

模型负责理解复杂表达和组合工具，但外部模型不是核心查询能力的唯一依赖。模型不可用或没有产生成功工具调用时，确定性链路仍能处理商户推荐、优惠券、资格和知识查询，并把 `fallback`、模型适配器和转换事件写入轨迹。

### 5. 结果可信具体依靠什么？

主要依靠：只读工具白名单、严格参数校验、真实后端查询、只从成功工具结果提取卡片、卡片身份去重、一次性操作 Token 脱敏，以及写操作必须由用户单独确认。最终库存、资格和活动状态不使用会话历史作为事实。

### 6. 为什么用 Redis？

状态变化频繁，工作流主要用于近期调试、实时展示和故障定位。Redis 支持低延迟写入、TTL、List 和 Set，适合保存短期快照、用户最近执行索引和活跃工作流集合。它不是永久审计库；如果需要长期合规审计，可以异步写入 PostgreSQL、ClickHouse 或可观测平台。

### 7. 为什么不用 LangGraph 或 Temporal？

当前主要是模型工具链和确定性链两条分支，状态转换固定，轻量状态机更容易与 FastAPI、Redis 和已有业务服务集成。出现人工审批、长时间暂停、复杂循环、多 Agent 协作或跨服务可靠恢复后，再引入专门工作流框架更合适。

## 十三、当前边界

面试时可以主动说明以下边界：

- `resolvedIntents` 是工具计划的业务标签，不包含独立分类置信度；
- 模型可能规划参数错误的工具，因此需要同时查看 `plannedToolCalls`、`toolCalls` 和 Harness 状态；
- 确定性路径仍使用本地规则选择基础查询工具；
- SSE 状态实时推送，但回答是服务端整理后的字符分段，不是模型逐 Token 输出；
- 超时回收只在服务启动时执行，生产环境可增加周期任务或恢复 Worker；
- Redis 工作流快照保留 7 天，不承担永久审计；
- 当前 Harness 只开放只读工具，写操作仍走确认接口和原业务校验。

最容易被追问的三个点：

1. 10 个状态是状态全集，不是每次请求都会经过全部状态；
2. `INTENTS_RESOLVED` 位于 Agent 生成工具计划之后、工具执行之前；
3. 超时恢复只标记失败并保留现场，不会自动重新执行旧请求。

