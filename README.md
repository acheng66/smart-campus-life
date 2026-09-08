# 智享校园生活

后端为独立的 FastAPI 服务，代码位于 `smart-campus-life-python/`，数据库初始化 SQL 位于 `smart-campus-life-python/db/`。

## 从根目录运行 Python 服务

你当前就在本目录时，按以下顺序执行即可：

```bash
# 首次安装或依赖更新后执行；你最开始的命令现在可直接在根目录使用
python3 -m venv .venv
.venv/bin/pip install -c constraints.txt -e '.[dev]'

# 创建或复用 smart-campus-life-python/.env
make python-env

# 启动 FastAPI，地址为 http://127.0.0.1:8082/docs
make python-run
```

`make python-env` 不会覆盖已经存在的 `.env`。请编辑 `smart-campus-life-python/.env`，填入本机 MySQL 密码；不要把真实密码写进 `.env.example`。
无论从根目录还是 Python 子目录启动，服务都会读取这个子目录中的 `.env`。
其中的相对上传目录和知识库目录也会固定在 Python 子项目内。

另开一个终端，可验证服务：

```bash
make python-test
curl http://127.0.0.1:8082/health/ready
```

若本机没有 MySQL 或 Redis，可启动开发依赖：

```bash
make python-deps
```

这会使用 MySQL `3307`、Redis `6380`。随后将 `smart-campus-life-python/.env.docker.example` 中的连接配置复制到你的 `.env`（不要覆盖其中已填写的其他本地设置）。停止依赖服务：

```bash
make python-deps-down
```

### 一条命令启动完整 Docker 环境

不想在本机安装 Python、MySQL 或 Redis 时，直接执行：

```bash
make python-docker-run
```

它会构建 FastAPI 容器与秒杀 worker，并同时启动 MySQL、Redis、RabbitMQ 和 API。首次启动会导入演示数据与知识库种子；完成后访问 `http://127.0.0.1:8082/docs`。RabbitMQ 管理界面是 `http://127.0.0.1:15672`（开发账号 `guest` / `guest`）。容器内的上传文件保存在独立 Docker 数据卷中。

### 启动完整语义知识库

语义检索需要一个 OpenAI 兼容的 Embedding 服务。先在终端设置密钥，再启动：

```bash
export RAG_EMBEDDING_API_KEY='你的 Embedding 密钥'
make python-rag-run
```

这会额外启动 PostgreSQL + pgvector、Elasticsearch 和 RAG Outbox worker。未设置密钥时，应用仍会安全使用 MySQL 关键词检索，不会调用外部模型。

完整接口与迁移说明见 [Python 服务说明](smart-campus-life-python/README.md)。

网页端位于 `smart-campus-life-web/`；生产反向代理、变量模板与 MySQL 备份脚本位于 `deploy/`。

完整 Docker 环境启动后，可运行 `make python-e2e` 执行真实 HTTP 冒烟测试。

## 升级已有环境

已有数据库请先阅读 [升级说明](deploy/UPGRADE.md)，执行 V7 点赞表迁移并导入历史点赞。
秒杀生产者和 worker 必须一起升级，升级前处理完旧版本排队订单。
根目录 `pyproject.toml` 是唯一安装入口；`constraints.txt` 保存本轮测试使用的依赖版本。

测试：`make python-test` 和 `node --test smart-campus-life-web/client.test.mjs`。
真实 Redis／MySQL 并发测试会自行创建临时数据目录和独立 Unix socket，不使用现有服务；本机缺少对应服务端程序时跳过该类测试。CI 安装这两个程序并执行测试。
