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
