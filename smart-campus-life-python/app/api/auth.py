"""处理手机号登录、Redis Token 会话与当前用户身份解析。"""

import secrets
import string

from fastapi import Header, HTTPException
from redis import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.schemas import UserResponse

settings = get_settings()
redis_client = Redis.from_url(settings.redis_url, decode_responses=True)

LOGIN_CODE_TTL_SECONDS = 120
LOGIN_TOKEN_TTL_SECONDS = 24 * 60 * 60
LOGIN_CODE_KEY = "login:code:"
LOGIN_TOKEN_KEY = "login:token:"


def generate_verification_code() -> str:
    return "".join(secrets.choice(string.digits) for _ in range(6))


def create_login_token(user: UserResponse) -> str:
    token = secrets.token_urlsafe(24)
    token_key = f"{LOGIN_TOKEN_KEY}{token}"
    redis_client.hset(
        token_key,
        mapping={
            "id": str(user.id),
            "nickName": user.nick_name or "",
            "icon": user.icon or "",
            "role": str(user.role),
        },
    )
    redis_client.expire(token_key, LOGIN_TOKEN_TTL_SECONDS)
    return token


def current_user(authorization: str | None = Header(default=None)) -> UserResponse:
    """Resolve the raw token stored in the Java-compatible Authorization header."""
    if not authorization:
        raise HTTPException(status_code=401, detail="未登录")
    token = authorization.strip()
    token_key = f"{LOGIN_TOKEN_KEY}{token}"
    try:
        data = redis_client.hgetall(token_key)
    except RedisError as error:
        raise HTTPException(status_code=503, detail="登录服务暂不可用") from error
    if not data:
        raise HTTPException(status_code=401, detail="登录已失效")
    redis_client.expire(token_key, LOGIN_TOKEN_TTL_SECONDS)
    return UserResponse(
        id=int(data["id"]),
        nick_name=data.get("nickName"),
        icon=data.get("icon"),
        role=int(data.get("role", 0)),
    )


def revoke_user_tokens(user_id: int) -> None:
    """Remove all active sessions for a user after a role or ownership change."""
    pipeline = redis_client.pipeline()
    keys = list(redis_client.scan_iter(match=f"{LOGIN_TOKEN_KEY}*", count=100))
    for key in keys:
        if redis_client.hget(key, "id") == str(user_id):
            pipeline.delete(key)
    pipeline.execute()
