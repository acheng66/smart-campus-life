"""复用模型与 Embedding 服务的 HTTP 连接，避免每次请求重新建连。"""

import atexit
from functools import lru_cache

import httpx


@lru_cache(maxsize=1)
def model_http_client() -> httpx.Client:
    client = httpx.Client(limits=httpx.Limits(max_connections=32, max_keepalive_connections=16))
    atexit.register(client.close)
    return client
