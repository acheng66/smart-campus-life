"""Reuse bounded HTTP connections across model calls within one process."""

import atexit
from functools import lru_cache

import httpx


@lru_cache(maxsize=1)
def model_http_client() -> httpx.Client:
    client = httpx.Client(limits=httpx.Limits(max_connections=32, max_keepalive_connections=16))
    atexit.register(client.close)
    return client
