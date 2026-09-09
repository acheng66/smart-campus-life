# 智享校园生活服务（Python 后端与 AI Agent）

这是独立运行的 FastAPI 校园生活后端与 AI Agent 平台。数据库初始化 SQL 与迁移脚本位于本目录的 `db/`；应用本身不在启动时修改 MySQL 结构。

## 已迁移

- `GET /health`（进程存活）与 `GET /health/ready`（MySQL、Redis、RabbitMQ 就绪检查）
- `GET /shop/{id}`
- `GET /shop/of/type?typeId=...&current=1`；传入合法经纬度 `x`、`y` 时，返回 5km 内店铺并按距离（米）排序
- `GET /shop/of/name?name=...&current=1`
- `GET /voucher/list/{shopId}`（普通券与秒杀券库存合并返回）
- `POST /user/code?phone=...`、`POST /user/login`、`POST /user/logout`、`GET /user/me`
- 笔记：读取、发布、点赞、点赞名单与关注流（`/blog`）
- 评论：按笔记分页读取、发表评论与本人逻辑删除（`/blog-comments`）
- 关注、取关、是否关注与共同关注（`/follow`）
- 普通券领取、我的优惠券列表（`/voucher-order`）
- 秒杀券领取（Redis Lua 原子预占与 Stream Outbox + 后台确认投递 RabbitMQ + 独立 worker 幂等落库；失败延迟重试和幂等补偿）
- 商户分类列表（`GET /shop-type/list`）
- 按管理员/商家权限查看和编辑店铺（`/shop/manage/mine`、`PUT /shop`）
- 管理员/商家优惠券管理：创建、编辑、上下架和删除（`/voucher`）
- 管理员用户角色、店铺创建与商家归属管理（`/admin`）
- 用户资料、签到与连续签到统计（`/user/info/{id}`、`/user/sign`）
- 笔记图片上传、删除与静态访问（`/upload/blog`、`/blogs/...`）
- 校园助手受控工具编排、SSE 流、工作流时间线、确认领券与长期偏好记忆（`/agent`；默认无模型确定性模式）
- Agent Harness：统一 OpenAI 兼容模型适配、显式只读工具注册、参数校验、工具执行轨迹与管理员只读回放（`/admin/harness`）
- 助手会对已发布的商家资料进行轻量关键词检索；实时库存与活动仍以业务接口为准
- 优惠券的兑换、找零、核销等静态规则会优先检索已审核资料；库存、领取资格和活动仍走实时业务查询
- 商家可管理 TXT/Markdown/HTML/PDF/Word/RTF 知识资料；上传后由独立解析 Worker 提取章节、段落与页码结构，扫描版 PDF 自动 OCR，管理员审核发布后才可被助手检索
- 启用 RAG 后，审核/重建操作会写入 MySQL Outbox；独立 worker 将切片异步写入 pgvector 与 Elasticsearch，并以语义 + BM25 融合检索

这些接口沿用 Java 项目的 `{ success, errorMsg, data, total }` 返回格式，以降低前端切换成本。
店铺详情会复用原有 Redis 键 `cache:shop:{id}`；Redis 不可用时会自动回退 MySQL。
店铺分类列表同样复用 `cache:shop:type:v2`，缓存 30 分钟。
笔记图片必须登录后上传；删除仅允许上传者或管理员执行。图片删除凭证在 Redis 中保留 7 天。

## Agent Harness 调试

Harness 不把业务写操作暴露给模型。当前注册的商户搜索、商户券、我的券、券资格、条件推荐、可领券和知识库检索工具全部为只读；领取优惠券仍必须通过原有确认令牌与业务接口完成。

管理员登录后可使用以下接口查看工具目录、执行轨迹和回放：

```text
GET  /admin/harness/catalog
GET  /admin/harness/runs/{traceId}
POST /admin/harness/runs/{traceId}/replay
```

浏览器调试页为 `http://127.0.0.1:8082/admin/harness/console`。在页面中粘贴管理员登录令牌后可查看工具清单与 trace；默认“确定性回放”不调用模型，也不会写入用户的会话、偏好、优惠券或订单数据。

## 本地运行

```bash
cd smart-campus-life-python
python3 -m venv .venv
source .venv/bin/activate
pip install -c ../constraints.txt -e '..[dev]'
cp .env.example .env
# 编辑 .env，填入 MySQL 密码
# 如网页前端不在 5173 端口，同时修改 CORS_ORIGINS
uvicorn app.main:app --reload --port 8082
```

启动后访问 `http://127.0.0.1:8082/docs` 查看接口文档；执行测试：

```bash
pytest
```

服务刚启动时，可用以下地址确认配置是否真正可用：

```bash
curl http://127.0.0.1:8082/health/ready
```

若 MySQL、Redis 或 RabbitMQ 未启动、端口或密码填写错误，该接口会返回 `503` 和“依赖服务暂不可用”。具体连接信息不会在响应中泄露。

每个响应都会带 `X-Request-ID`。遇到问题时可将该值提供给开发者定位服务端日志；日志不会记录验证码、令牌或请求体。
网页前端也可以跨域发送该请求头。

### 连接网页前端

开发环境默认只允许 `http://127.0.0.1:5173` 和 `http://localhost:5173` 这两个前端地址跨域访问。若你的前端端口或域名不同，请在 `.env` 设置：

```env
CORS_ORIGINS=http://127.0.0.1:你的前端端口,https://你的前端域名
```

请勿把它设为 `*`，因为登录接口使用带凭据的跨域请求。

### 使用 Docker 启动依赖服务

不想复用本机的 MySQL 与 Redis 时，可在本目录执行：

```bash
docker compose -f docker-compose.dev.yml up -d
cp .env.docker.example .env
uvicorn app.main:app --reload --port 8082
```

该 Compose 使用 MySQL `3307`、Redis `6380`、RabbitMQ `5672`（管理界面 `15672`，默认账号 `guest`），并在首次创建 Docker 数据卷时依次导入原项目的
校园数据、用户角色、店铺归属迁移与已发布的知识库种子资料。查看启动状态：

```bash
docker compose -f docker-compose.dev.yml ps
```

如需重新导入演示数据，可先执行 `docker compose -f docker-compose.dev.yml down -v`；这会删除该
Compose 创建的数据库和缓存数据卷。

若希望连 Python API 也运行在 Docker 中，请从项目根目录执行 `make python-docker-run`。

## 后续增强

1. 秒杀死信订单的管理/人工补偿入口与缓存修复任务；
2. Agent Golden Dataset 的持续扩展与 CI 门禁。

验证码会保存到 Redis（默认 `localhost:6379` 的第 6 号库），开发环境会将验证码输出到服务端日志。
同一手机号 60 秒内只能请求一次。生产环境尚未接入短信供应商时接口明确返回失败，不会声称验证码已发送，也不会记录验证码。
同一验证码窗口最多允许错误 5 次；超过后需重新获取验证码。

升级已有环境前请阅读 [升级说明](../deploy/UPGRADE.md)，避免新旧秒杀生产者和消费者混用。

### Agent 工具规划

助手默认是安全的确定性查询模式。需要接入 DeepSeek 等 OpenAI 兼容模型时，在 `.env` 设置
`AGENT_AI_ENABLED=true`、`DEEPSEEK_API_KEY`、`DEEPSEEK_BASE_URL` 和 `DEEPSEEK_MODEL`。请求不会先经过
独立的意图分类器；模型直接读取问题、会话上下文和全部 7 个只读业务工具，自主选择并组合查询。最终回答使用服务端工具结果和模板，不直接展示模型自由生成的业务断言；
业务卡片、库存判断与领券确认仍完全由 Python 服务控制。模型生成工具计划后、工具执行前，系统根据计划生成 `resolvedIntents`，仅用于执行追踪和统计，不参与工具选择。模型不可调用写工具，超时、异常或不安全输出会自动回退到确定性链路。

### 可选持久化 Agent 记忆

默认 Redis 保存最近 16 条会话消息，并保留 24 小时。启用 RAG Docker profile 后，会话与明确偏好会 append-only 保存到 PostgreSQL；每次对话只写入一个去重的摘要任务，`memory-worker` 在后台使用 LLM 做增量摘要（模型未配置时采用确定性降级）。消息保留 UUID `message_id` 作为业务标识，并使用 PostgreSQL 自增 `message_seq` 推进摘要游标；摘要保留 4 条重叠消息，并通过带 Token 校验和 Watchdog 自动续期的 Redis 分布式锁防止多 Worker 重复压缩。锁默认 90 秒过期、每 30 秒续期，锁丢失后旧 Worker 不会提交摘要。摘要和语义历史片段均被标为非权威上下文，实时库存、资格、价格和活动必须重新调用业务工具确认。Redis 缓存过期时会自动恢复“最新摘要 + 最近原始消息”的上下文：

```env
AGENT_MEMORY_PERSISTENCE_ENABLED=true
AGENT_MEMORY_DATABASE_URL=postgresql://rag:rag@localhost:5433/smart_campus_rag
AGENT_MEMORY_SCHEMA_NAME=public
AGENT_MEMORY_SUMMARY_POLL_SECONDS=3
```

默认会将长期 PostgreSQL 消息保留 180 天、摘要和审计日志保留 365 天；`memory-worker` 每小时执行一次清理。持久化前会脱敏常见手机号、邮箱和 API 密钥。用户可通过 `DELETE /agent/conversations/{conversationId}` 删除单次对话，或通过 `DELETE /agent/privacy` 清除全部 Agent 会话、偏好、向量和短期 Redis 状态。

显式用户偏好优先使用 OpenAI 兼容模型输出受限 JSON 候选项，再由服务端校验分类白名单、置信度（默认不低于 `0.85`）、原文证据、预算范围和表达形式后写入；模型超时、异常或返回非法 JSON 时才回退到正则。模型不能删除偏好，也不会根据一次性推荐条件、第三方偏好或推测创建记忆。可通过下列配置关闭模型抽取：

```env
AGENT_MEMORY_PREFERENCE_EXTRACTION_ENABLED=true
AGENT_MEMORY_PREFERENCE_MIN_CONFIDENCE=0.85
```

如已配置 RAG Embedding，可启用可选的 Memory RAG：消息先脱敏、再由 `memory-worker` 异步写入 pgvector；Worker 会分批补齐启用功能前的历史消息，并在发送给 Embedding 服务前再次脱敏。后续提问会检索最多 3 条同一用户的历史用户消息。该结果仅作为偏好线索，不作为业务事实：

```env
AGENT_MEMORY_VECTOR_ENABLED=true
AGENT_MEMORY_VECTOR_TOP_K=3
AGENT_MEMORY_VECTOR_BACKFILL_BATCH_SIZE=100
```

服务会自动创建 `agent_conversation`、`agent_message`、`agent_conversation_summary`、`agent_summary_task` 和 `agent_user_memory` 表。`make python-rag-run` 会同时启动 `memory-worker`。Agent 工作流快照在 Redis 保留 7 天，包含真实 `fallback` 标记、各状态 `stageDurationsMs`、工具轨迹和去除一次性确认 Token 后的 `trustedCards`。普通未捕获异常会立即进入 `FAILED`；服务重启后，超过 30 分钟仍未结束的工作流也会标记失败，绝不自动重放可能过期的业务请求。`/agent/chat/stream` 使用请求内事件队列实时推送状态，最终回答统一分块发送服务端已验证文本；每个 API 进程最多运行 8 个流式工作线程，事件队列有容量上限，客户端断开后停止继续入队。

### 可选完整混合 RAG

默认只使用 MySQL 关键词检索，不需要额外服务。若需要 pgvector 语义检索与 Elasticsearch BM25，请设置：

```env
RAG_ENABLED=true
RAG_EMBEDDING_API_KEY=你的Embedding密钥
RAG_EMBEDDING_BASE_URL=https://你的兼容接口/v1
RAG_EMBEDDING_MODEL=你的Embedding模型
RAG_EMBEDDING_DIMENSIONS=1024
RAG_QUERY_REWRITE_ENABLED=true
RAG_RERANKER_ENABLED=true
RAG_RERANKER_BASE_URL=https://api.siliconflow.cn
RAG_RERANKER_MODEL=BAAI/bge-reranker-v2-m3
```

然后从项目根目录执行 `make python-rag-run`。检索与 Java 版一致为：查询改写（可选 DeepSeek）→ 原问题与改写问题双路 pgvector/Elasticsearch 召回 → RRF 融合 → SiliconFlow `BAAI/bge-reranker-v2-m3` 二次重排。Reranker 未单独配置密钥时复用 `RAG_EMBEDDING_API_KEY`；任一增强调用失败都会保留 RRF 排序并继续服务。审核发布、替换、删除和重新索引会产生可重试的 MySQL Outbox 任务。RAG Worker 还会从 MySQL 商户、类型和上架券生成商户画像，同步到 `rag_shop_catalog` 与 `campus_shops`，用于“平价、适合晚餐、附近”等自然语言商户 Hybrid Search；召回结果仍会回到 MySQL/Redis 重新校验实时价格、距离和可用券。

### Agent 自然语言筛选

模型模式下，Agent 可自主选择 7 个只读工具。`recommendShops` 接收 `keyword`、`hasVoucher`、`meal`、`nearby`、`maxAvgPrice`、`minScore`、`sortBy` 等结构化条件；`queryAvailableVouchers` 接收 `shopId`、`keyword`、`onlyAvailable`。模型只负责提取条件，参数会被 Tool Registry 校验；商户、库存、领券资格和卡片始终由后端事实源生成。模型调用失败或未成功调用工具时，服务自动回退确定性查询；券资格和库存请求固定走精确后端查询。

### 知识文档解析与 OCR

知识资料上传时只落盘、写入 MySQL 文档记录和解析 Outbox，接口立即返回“解析中”；独立 `knowledge-worker` 完成解析、OCR 与结构化切片，成功后才变为“待审核”。原文件保存在私有目录，结构化切片是 MySQL 事实源，随后仍按既有审核与 RAG Outbox 流程索引。支持：

- TXT、Markdown、HTML：保留 Markdown/HTML 标题与自然段；HTML 会排除 `script`、`style` 内容；
- DOCX：识别 Word 标题样式、段落和表格行；
- PDF：按页提取文字。某页文字少于 20 字时，自动将该页渲染为图片并用 Tesseract `chi_sim+eng` OCR；
- DOC/RTF、损坏或无法由本地解析器处理的文件：可选转发至 Apache Tika Server。

切片以“章节 → 段落”为边界，默认最多 900 字符，并保留前一个自然段作为重叠；章节标题写入 `section_title`，由向量索引和 BM25 索引分别参与召回。普通 TXT 等无标题资料会使用“字段标签 → 文档标题”的规则自动补齐 `section_title`，不会留下空元数据。Docker API 与解析 Worker 镜像已安装 Tesseract 与简体中文语言包。若在本机直接运行，需要自行安装 Tesseract（macOS 可执行 `brew install tesseract tesseract-lang`）。

Tika 默认不启动，也不是 PDF/DOCX 所必需。若需要旧版 `.doc`、RTF 或额外格式支持，运行自己的 Tika Server 后在 `.env` 配置：

```env
KNOWLEDGE_TIKA_SERVER_URL=http://127.0.0.1:9998
```

解析任务默认 2 秒轮询、最多重试 3 次；卡死超过 15 分钟会回收重试，最终失败的文档标记为“解析失败”。

### 检索过滤、压缩与任务恢复

- 每个索引切片都携带精确元数据：`physicalId`（物理切片 ID）、`businessId`（关联业务实体）、`indexVersion`、`kind`、`shopId`、`voucherType`、`status` 与 `documentId`。这些字段采用 PostgreSQL 列与 Elasticsearch `keyword/number` 映射，而不是 CJK 全文分词字段；`title`、`sectionTitle`、`content` 才用于中文检索。
- `hybrid_search` 与 Harness 的 `retrieveKnowledge` 可按 `shopId`、`documentId`、`kind`、`businessId`、`voucherType` 同时过滤，避免跨商户、跨资料类型或跨券类型混入结果。资料上传/替换接口可选传 `kind`（如 `MENU`、`VOUCHER_RULE`）与 `voucher_type`（`NONE`、`NORMAL`、`SECKILL`）。
- 检索卡片不再直接截断前 240 字，而是经独立的确定性 Context Compression 模块按问题命中句抽取，保持原文顺序且不生成新事实；仍受 `RAG_CARD_CONTEXT_CHARS=240` 上限保护。
- RAG 索引 Worker 会扫描超过 `RAG_OUTBOX_PROCESSING_TIMEOUT_SECONDS=900` 的 `PROCESSING` 任务，将其回收为可重试状态；达到最大重试次数后标记失败，避免任务因 Worker 崩溃永久卡死。
- 每小时执行一次 MySQL 已发布切片与 pgvector / Elasticsearch 的按“文档 ID + 版本 + 切片数”对账；不一致会写入幂等 UPSERT/DELETE Outbox 任务。旧版本任务只影响对应版本，不能删除新版本索引。
- Hybrid 检索要求 `RAG_MIN_RRF_SCORE`，Reranker 生效时还要求 `RAG_MIN_RERANK_SCORE`；不满足阈值时返回“未找到足够可靠资料”，不使用弱相关片段生成回答。
- 上传阶段校验 PDF/DOCX/DOC/RTF 的真实文件签名、UTF-8 文本编码和 DOCX 压缩异常；解析后会隔离包含典型提示注入语句的内容，避免其进入索引和模型上下文。
- 知识卡片返回 `citation`：包含 `documentId`、`documentVersion`、`chunkId`、`sectionTitle`，PDF 还会提供 `page`，便于前端跳转和管理员审计。

已有本地 MySQL 数据库不会自动执行新迁移；首次使用上述资料元数据前，在项目根目录运行一次：

```bash
mysql -u root -p smart_campus_life < smart-campus-life-python/db/migrations/V6__add_knowledge_index_metadata.sql
```

之后重启 `rag-worker`。它会检测旧 pgvector / Elasticsearch 文档缺少 `physicalId`，自动为所有已发布资料写入幂等 UPSERT 任务并补齐索引。

### RAG 检索基准评测

基准集位于 `benchmarks/rag_retrieval_cases.json`，包含 100 条人工标注问题；每条问题指定一个目标知识切片。评测比较单路向量、单路关键词和当前部署的 Hybrid RAG，输出 Hit@1、Hit@3 与端到端平均耗时。它只评估检索命中，不评估模型生成答案。

在 RAG 服务已启动、Outbox 已完成索引后，从项目根目录运行：

```bash
docker compose --env-file .env -f smart-campus-life-python/docker-compose.dev.yml \
  --profile rag run --rm --no-deps -v "$PWD:/workspace" rag-worker \
  python /workspace/scripts/evaluate_rag_retrieval.py \
  --report /workspace/smart-campus-life-python/benchmarks/rag_retrieval_report.json
```

报告会写入 `benchmarks/rag_retrieval_report.json`。该基准使用项目内的合成商家知识资料，仅能说明固定评测集上的效果；更换 Embedding、Reranker、知识库或问题集后必须重新运行，不能复用历史指标。

### 本轮可靠性更新

- `GET /voucher-order/status/{orderId}`：仅返回当前用户订单的 `PENDING`、`SUCCEEDED` 或 `FAILED` 状态。成功结果优先读取 MySQL。终态 Redis 状态保留 7 天。
- `GET /voucher-order/for-voucher/{voucherId}`：按当前用户与券恢复领取结果，处理受理响应丢失的情况；没有记录时 `data` 为 null。
- 领取接口、我的券和助手卡片中的订单 ID 使用十进制字符串，避免 JavaScript BIGINT 精度损失。
- `PUT /blog/like/{blogId}?liked=true` 与 `?liked=false` 为幂等的点赞／取消点赞；省略参数保留旧版切换行为。点赞归属与计数在 MySQL 同一事务内提交。
- `RAG_QUERY_REWRITE_FOLLOWUPS_ONLY=true` 为默认值，只对有历史上下文且含指代词的问题调用改写模型；设为 false 可恢复原来的全量改写策略。模型 HTTP 和 Elasticsearch 客户端复用连接。检索评测新增时间戳和 P95 延迟，历史报告未重新生成。
- 根目录 `pyproject.toml` 是唯一依赖定义；从本目录安装请运行 `pip install -c ../constraints.txt -e "..[dev]"`。
