# 智享校园生活服务（Python 迁移版）

这是独立运行的 FastAPI 校园生活后端。数据库初始化 SQL 与迁移脚本位于本目录的 `db/`。
数据仍被保留在仓库中，便于逐个核对并迁移功能；Python 服务不会执行建表或修改既有数据结构。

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
- 秒杀券领取（Redis Lua 预占 + RabbitMQ 持久化消息 + 独立 worker 幂等落库；失败延迟重试，超限进入死信队列）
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
- 商家可管理 TXT/Markdown/HTML 知识资料，管理员审核发布后才可被助手检索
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
pip install -e '.[dev]'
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
2. PDF/Word 等更多知识文档格式解析；
3. Agent Golden Dataset 的持续扩展与 CI 门禁。

验证码会保存到 Redis（默认 `localhost:6379` 的第 6 号库），开发环境会将验证码输出到服务端日志。
同一手机号 60 秒内只能请求一次。生产环境必须替换为短信服务商，且不会记录验证码。
同一验证码窗口最多允许错误 5 次；超过后需重新获取验证码。

在 Python 版本验证通过前，请继续运行原 Java 服务来承接尚未迁移的写入接口。

### 可选模型润色

助手默认是安全的确定性查询模式。需要接入 DeepSeek 等 OpenAI 兼容模型时，在 `.env` 设置
`AGENT_AI_ENABLED=true`、`DEEPSEEK_API_KEY`、`DEEPSEEK_BASE_URL` 和 `DEEPSEEK_MODEL`。模型可以从
`searchShops`、`queryShopVouchers`、`queryMyVouchers`、`checkVoucherEligibility` 四个只读工具中规划查询；
业务卡片、库存判断与领券确认仍完全由 Python 服务控制。模型不可调用写工具，超时、异常或不安全输出会自动回退到确定性链路。

### 可选持久化 Agent 记忆

默认 Redis 保存最近 16 条会话消息，并保留 24 小时。启用 RAG Docker profile 后，可以同时把会话与明确偏好以 append-only 方式保存到 PostgreSQL；Redis 缓存过期时会自动恢复最近上下文：

```env
AGENT_MEMORY_PERSISTENCE_ENABLED=true
AGENT_MEMORY_DATABASE_URL=postgresql://rag:rag@localhost:5433/smart_campus_rag
AGENT_MEMORY_SCHEMA_NAME=public
```

服务会自动创建 `agent_conversation`、`agent_message`、`agent_conversation_summary` 和 `agent_user_memory` 表。工作流快照保留 7 天；服务重启后，超过 30 分钟仍未结束的工作流会被标记为失败，绝不自动重放可能过期的业务请求。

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

然后从项目根目录执行 `make python-rag-run`。检索与 Java 版一致为：查询改写（可选 DeepSeek）→ 原问题与改写问题双路 pgvector/Elasticsearch 召回 → RRF 融合 → SiliconFlow `BAAI/bge-reranker-v2-m3` 二次重排。Reranker 未单独配置密钥时复用 `RAG_EMBEDDING_API_KEY`；任一增强调用失败都会保留 RRF 排序并继续服务。审核发布、替换、删除和重新索引会产生可重试的 MySQL Outbox 任务。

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
