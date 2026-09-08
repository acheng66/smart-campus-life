# 可靠性更新升级说明

这些步骤用于已有数据的环境。本次代码修改没有执行现有数据库迁移，也没有重启现有容器。

## 1. 暂停旧版本写入并处理旧队列

停止接收新的点赞和领券请求，保持旧秒杀 worker 运行，直到旧主队列、重试队列及未确认消息均已处理完毕。检查死信队列，确认其中订单的最终结果。然后停止旧 API 与旧 worker，再部署新版本。

新消费者要求消息具有对应的 Redis 受理记录；旧消息没有该记录。不得把仍有旧待处理订单的队列直接交给新 worker。RabbitMQ 新增独立数据卷与固定 hostname；第一次切换数据卷前必须完成上述清队列步骤。

## 2. 迁移点赞记录

确认 Python 子目录 `.env` 仍连接需要升级的原 MySQL 和 Redis，备份数据库与 Redis 后，从项目根目录执行：

```bash
.venv/bin/pip install -c constraints.txt -e '.[dev]'
mysql -u root -p smart_campus_life < smart-campus-life-python/db/migrations/V7__add_blog_like.sql
.venv/bin/python scripts/migrate_blog_likes.py
```

V7 只创建新表；导入脚本可以重复执行，不删除原 Redis 记录。原项目演示数据中没有用户归属的历史点赞计数会保留；导入后新增点赞和取消点赞使用 MySQL 记录及事务维护。导入期间必须保持旧 API 的点赞写入停止，不能让新旧实现同时写。

新环境首次创建 MySQL 数据卷时，Compose 自动执行 V7；已有数据卷不会重新执行初始化 SQL。

## 3. 确认连接目标

Compose 现在默认连接容器内 `mysql:3306/smart_campus_life` 和 `postgres:5432/smart_campus_rag`，与初始化用户匹配。`make python-deps` 会启动 MySQL、Redis、RabbitMQ；无根目录 `.env` 时使用 `.env.docker.example` 作为 Compose 变量模板。

如需继续复用原本宿主机数据库，在根目录 `.env` 中显式设置以下变量，替换其中的占位值；不要提交实际密码：

```dotenv
CAMPUS_DATABASE_URL=mysql+pymysql://用户名:URL编码后的密码@host.docker.internal:3306/smart_campus_life?charset=utf8mb4
CAMPUS_RAG_DATABASE_URL=postgresql://用户名:URL编码后的密码@数据库地址:5432/数据库名
```

旧的 `JAVA_MYSQL_PASSWORD`、`JAVA_RAG_POSTGRES_PASSWORD` 不再决定这些连接地址。Python 本地启动仍使用子目录 `.env` 的 `DATABASE_URL`、`RAG_DATABASE_URL`。只修改 Compose 连接配置不会迁移原数据库数据。

## 4. Redis 和 RabbitMQ 持久化

秒杀预占库存与 Stream Outbox 由同一个 Lua 脚本写入；worker 只在 RabbitMQ 确认投递后删除 Outbox 条目。不确定的投递重试可能产生重复消息，消费者通过数据库唯一约束与行锁幂等处理。

Redis 是待处理订单的持久化依赖，不再只是可随意清理的缓存。Compose 启用 AOF、`appendfsync always`、`noeviction`，RabbitMQ 也使用数据卷。外部 Redis 必须使用相应持久化和禁止淘汰配置。备份与恢复时保持库存、受理记录、Outbox、订单序列一致；不要单独清空这些键。磁盘或整个 Redis 数据卷丢失仍需要从备份恢复，不能靠 MySQL 自动恢复尚未落库的订单。

订单 ID 由共享 Redis 序列生成，API 多进程不再依赖固定 Snowflake 节点编号。序列缺失时以数据库最大已提交 ID 作为初始化下界；恢复操作仍应暂停所有写入，避免丢失在途受理记录。

## 5. 接口和前端

- 订单 ID 返回字符串，调用方不要转换成 JavaScript `Number`。
- `GET /voucher-order/status/{orderId}` 查询当前用户订单结果。
- `GET /voucher-order/for-voucher/{voucherId}` 在受理响应丢失时恢复结果。
- 点赞推荐显式传 `?liked=true`／`?liked=false`；省略参数继续使用旧切换语义，旧切换请求不适合自动重试。
- 线上前端使用同源 `/api`，部署 Nginx 配置同步设置流式代理；本地 5173 端口仍直连 8082。浏览器已有 `campusApi` 自定义值时需要自行更新。
- 模型继续负责意图识别和只读工具规划，业务回答使用服务端结果，SSE 不直接输出模型自由生成的断言。
- 生产短信尚未接入供应商，生产环境 `/user/code` 会明确返回未配置；开发环境保留日志验证码。

## 6. 验证

```bash
make python-test
node --test smart-campus-life-web/client.test.mjs
docker compose --env-file smart-campus-life-python/.env.docker.example -f smart-campus-life-python/docker-compose.dev.yml --profile api --profile rag config --quiet
```

真实 Redis/MySQL 回归测试使用临时数据目录和独立 Unix socket，不连接现有数据库。缺少 `redis-server` 或 `mysqld` 时对应测试会跳过，CI 安装这些服务端程序。

部署后再执行 `make python-e2e`，并使用测试账号完成登录、提问、领券、重查结果。RAG 改写策略发生变化，需在实际模型和知识库环境重新评测，不能把原有报告当作本次改动后的指标。
