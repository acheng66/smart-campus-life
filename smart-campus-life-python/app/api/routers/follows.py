"""用户关注关系接口：关注、取关、状态判断和共同关注查询。"""

from fastapi import APIRouter, Depends
from redis.exceptions import RedisError
from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from app.api.auth import current_user, redis_client
from app.api.result import fail, ok
from app.db import get_db
from app.models import Follow, User
from app.schemas import UserResponse

router = APIRouter(prefix="/follow", tags=["follows"])


@router.put("/{follow_user_id}/{is_follow}")
def set_follow(
    follow_user_id: int,
    is_follow: bool,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    if follow_user_id == user.id:
        return fail("不能关注自己")
    if db.get(User, follow_user_id) is None:
        return fail("用户不存在")

    relation = db.scalar(
        select(Follow).where(
            Follow.user_id == user.id, Follow.follow_user_id == follow_user_id
        )
    )
    if is_follow and relation is None:
        db.add(Follow(user_id=user.id, follow_user_id=follow_user_id))
        db.commit()
    elif not is_follow and relation is not None:
        db.execute(
            delete(Follow).where(
                Follow.user_id == user.id, Follow.follow_user_id == follow_user_id
            )
        )
        db.commit()

    # Redis holds a fast-path cache; the relational table remains the source of truth.
    try:
        key = f"follows:{user.id}"
        if is_follow:
            redis_client.sadd(key, str(follow_user_id))
        else:
            redis_client.srem(key, str(follow_user_id))
    except RedisError:
        return fail("关注关系已更新，但缓存同步失败")
    return ok()


@router.get("/or/not/{follow_user_id}")
def is_following(
    follow_user_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    relation = db.scalar(
        select(Follow.id).where(
            Follow.user_id == user.id, Follow.follow_user_id == follow_user_id
        )
    )
    return ok(relation is not None)


@router.get("/common/{other_user_id}")
def common_follows(
    other_user_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    other_followed_ids = select(Follow.follow_user_id).where(Follow.user_id == other_user_id)
    users = db.scalars(
        select(User)
        .join(Follow, Follow.follow_user_id == User.id)
        .where(Follow.user_id == user.id, User.id.in_(other_followed_ids))
        .order_by(User.id)
    ).all()
    return ok([UserResponse.model_validate(item).model_dump(by_alias=True) for item in users])
