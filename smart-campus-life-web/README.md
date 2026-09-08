# 智享校园生活网页端

这是直接调用 Python API 的零构建前端。启动 Python 服务后，在本目录执行：

```bash
python3 -m http.server 5173
```

访问 `http://127.0.0.1:5173`，右上角点击“登录”即可完成手机号验证码登录。开发环境中，验证码会写入 API 容器日志：

```bash
docker compose -f ../smart-campus-life-python/docker-compose.dev.yml --profile api logs --tail=30 api
```

登录后网页会自动保存浏览器令牌，并可直接调用店铺搜索、分类和校园助手 API。

支持多轮会话、流式状态、停止查询、资料来源、确认领券和订单结果重查。提交期间按钮禁用；领取响应丢失时按用户与券恢复结果，不重复消费确认令牌。

部署到 Nginx 时默认使用同源 `/api`；只有 localhost/127.0.0.1 的 5173 端口默认直连开发 API。旧浏览器若保存过 `campusApi`，需删除该自定义配置或将其改为正确地址。

运行前端逻辑与 SSE 测试：`node --test smart-campus-life-web/client.test.mjs`（从项目根目录执行）。
