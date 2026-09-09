"""用户接口：验证码登录、会话退出、资料查询和签到。"""

import logging
import re
import secrets
from datetime import datetime

from fastapi import APIRouter, Depends, Header, Query
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.auth import (
    LOGIN_CODE_KEY,
    LOGIN_CODE_TTL_SECONDS,
    LOGIN_TOKEN_KEY,
    create_login_token,
    current_user,
    generate_verification_code,
    redis_client,
)
from app.api.result import fail, ok
from app.core.config import get_settings
from app.db import get_db
from app.models import User, UserInfo
from app.schemas import LoginForm, UserInfoResponse, UserResponse

router = APIRouter(prefix="/user", tags=["users"])
PHONE_PATTERN = re.compile(r"^1[3-9]\d{9}$")
CODE_SEND_COOLDOWN_SECONDS = 60
CODE_SEND_COOLDOWN_KEY = "login:code:cooldown:"
LOGIN_ATTEMPT_KEY = "login:code:attempt:"
MAX_LOGIN_ATTEMPTS = 5
settings = get_settings()


def valid_phone(phone: str) -> bool:
    return bool(PHONE_PATTERN.fullmatch(phone))


def _reserve_code_send(phone: str) -> bool:
    """Allow one code request per phone per minute using an atomic Redis write."""
    return bool(
        redis_client.set(
            f"{CODE_SEND_COOLDOWN_KEY}{phone}",
            "1",
            ex=CODE_SEND_COOLDOWN_SECONDS,
            nx=True,
        )
    )


def _has_too_many_failed_attempts(phone: str) -> bool:
    return int(redis_client.get(f"{LOGIN_ATTEMPT_KEY}{phone}") or 0) >= MAX_LOGIN_ATTEMPTS


def _record_failed_attempt(phone: str) -> None:
    key = f"{LOGIN_ATTEMPT_KEY}{phone}"
    attempts = redis_client.incr(key)
    if attempts == 1:
        redis_client.expire(key, LOGIN_CODE_TTL_SECONDS)


@router.post("/code")
def send_code(phone: str = Query()) -> dict:
    if not valid_phone(phone):
        return fail("手机号格式无效！")
    if settings.app_env != "development":
        return fail("短信服务尚未配置，请联系管理员")
    try:
        if not _reserve_code_send(phone):
            return fail("验证码已发送，请稍后再试")
        code = generate_verification_code()
        redis_client.setex(f"{LOGIN_CODE_KEY}{phone}", LOGIN_CODE_TTL_SECONDS, code)
        # A new code starts a fresh verification window.
        redis_client.delete(f"{LOGIN_ATTEMPT_KEY}{phone}")
    except RedisError:
        return fail("验证码服务暂不可用")
    if settings.app_env == "development":
        # Use Uvicorn's configured error logger so this is visible in `docker compose logs`.
        # Replace this local-only output with a real SMS provider before production use.
        logging.getLogger("uvicorn.error").info(
            "[DEV ONLY] Login verification code for %s: %s", phone, code
        )
    return ok()


@router.post("/login")
def login(payload: LoginForm, db: Session = Depends(get_db)) -> dict:
    if not valid_phone(payload.phone):
        return fail("手机号格式无效！")
    try:
        if _has_too_many_failed_attempts(payload.phone):
            return fail("验证码尝试次数过多，请重新获取验证码")
        saved_code = redis_client.get(f"{LOGIN_CODE_KEY}{payload.phone}")
    except RedisError:
        return fail("验证码服务暂不可用")
    if not payload.code or not saved_code or not secrets.compare_digest(saved_code, payload.code):
        try:
            _record_failed_attempt(payload.phone)
        except RedisError:
            return fail("验证码服务暂不可用")
        return fail("验证码错误")

    user = db.scalar(select(User).where(User.phone == payload.phone))
    if user is None:
        # The current MySQL schema requires these columns, and SQLAlchemy otherwise
        # inserts explicit NULL values instead of using the database defaults.
        now = datetime.now()
        user = User(
            phone=payload.phone,
            nick_name=f"user_{secrets.token_hex(5)}",
            icon="",
            role=0,
            create_time=now,
            update_time=now,
        )
        db.add(user)
        db.commit()
        db.refresh(user)

    try:
        redis_client.delete(f"{LOGIN_CODE_KEY}{payload.phone}")
        redis_client.delete(f"{LOGIN_ATTEMPT_KEY}{payload.phone}")
        token = create_login_token(UserResponse.model_validate(user))
    except RedisError:
        return fail("登录服务暂不可用")
    return ok(token)


@router.post("/logout")
def logout(authorization: str | None = Header(default=None)) -> dict:
    if authorization:
        try:
            redis_client.delete(f"{LOGIN_TOKEN_KEY}{authorization.strip()}")
        except RedisError:
            return fail("登录服务暂不可用")
    return ok()


@router.get("/me")
def me(user: UserResponse = Depends(current_user)) -> dict:
    return ok(user.model_dump(by_alias=True))


@router.get("/info/{user_id}")
def get_user_info(user_id: int, db: Session = Depends(get_db)) -> dict:
    info = db.get(UserInfo, user_id)
    return ok(UserInfoResponse.model_validate(info).model_dump(by_alias=True) if info else None)


@router.post("/sign")
def sign_in(user: UserResponse = Depends(current_user)) -> dict:
    now = datetime.now()
    key = f"sign:{user.id}:{now:%Y%m}"
    try:
        redis_client.setbit(key, now.day - 1, 1)
    except RedisError:
        return fail("签到服务暂不可用")
    return ok()


@router.get("/sign/count")
def consecutive_sign_in_count(user: UserResponse = Depends(current_user)) -> dict:
    now = datetime.now()
    key = f"sign:{user.id}:{now:%Y%m}"
    try:
        count = 0
        for offset in range(now.day - 1, -1, -1):
            if not redis_client.getbit(key, offset):
                break
            count += 1
    except RedisError:
        return fail("签到服务暂不可用")
    return ok(count)


@router.get("/{user_id}")
def get_user(user_id: int, db: Session = Depends(get_db)) -> dict:
    user = db.get(User, user_id)
    return ok(UserResponse.model_validate(user).model_dump(by_alias=True) if user else None)
