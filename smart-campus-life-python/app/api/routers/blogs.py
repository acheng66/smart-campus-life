import time

from fastapi import APIRouter, Depends, Query
from redis.exceptions import RedisError
from sqlalchemy import case, func, select, update
from sqlalchemy.orm import Session

from app.api.auth import current_user, redis_client
from app.api.result import fail, ok
from app.db import get_db
from app.models import Blog, Follow, User
from app.schemas import BlogCreate, BlogResponse, UserResponse

router = APIRouter(prefix="/blog", tags=["blogs"])
PAGE_SIZE = 10


def serialize_blog(blog: Blog, name: str | None, icon: str | None) -> dict:
    """Add the non-persistent author fields that the original Java endpoint returns."""
    response = BlogResponse.model_validate(blog).model_copy(update={"name": name, "icon": icon})
    return response.model_dump(by_alias=True)


def list_blogs(statement, current: int, db: Session) -> list[dict]:
    page = statement.offset((current - 1) * PAGE_SIZE).limit(PAGE_SIZE)
    rows = db.execute(page).all()
    return [serialize_blog(blog, name, icon) for blog, name, icon in rows]


def blogs_by_ids(ids: list[int], db: Session) -> list[dict]:
    if not ids:
        return []
    ordering = case({blog_id: index for index, blog_id in enumerate(ids)}, value=Blog.id)
    rows = db.execute(
        select(Blog, User.nick_name, User.icon)
        .join(User, User.id == Blog.user_id)
        .where(Blog.id.in_(ids))
        .order_by(ordering)
    ).all()
    return [serialize_blog(blog, name, icon) for blog, name, icon in rows]


@router.get("/hot")
def hot_blogs(current: int = Query(default=1, ge=1), db: Session = Depends(get_db)) -> dict:
    statement = (
        select(Blog, User.nick_name, User.icon)
        .join(User, User.id == Blog.user_id)
        .order_by(Blog.liked.desc(), Blog.id.desc())
    )
    return ok(list_blogs(statement, current, db))


@router.get("/of/user")
def blogs_by_user(
    id: int, current: int = Query(default=1, ge=1), db: Session = Depends(get_db)
) -> dict:
    statement = (
        select(Blog, User.nick_name, User.icon)
        .join(User, User.id == Blog.user_id)
        .where(Blog.user_id == id)
        .order_by(Blog.id.desc())
    )
    return ok(list_blogs(statement, current, db))


@router.get("/of/me")
def my_blogs(
    current: int = Query(default=1, ge=1),
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    statement = (
        select(Blog, User.nick_name, User.icon)
        .join(User, User.id == Blog.user_id)
        .where(Blog.user_id == user.id)
        .order_by(Blog.id.desc())
    )
    return ok(list_blogs(statement, current, db))


@router.get("/{blog_id}")
def get_blog(blog_id: int, db: Session = Depends(get_db)) -> dict:
    row = db.execute(
        select(Blog, User.nick_name, User.icon)
        .join(User, User.id == Blog.user_id)
        .where(Blog.id == blog_id)
    ).one_or_none()
    if row is None:
        return fail("博客不存在")
    blog, name, icon = row
    return ok(serialize_blog(blog, name, icon))


@router.post("")
def create_blog(
    payload: BlogCreate,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    blog = Blog(
        shop_id=payload.shop_id,
        user_id=user.id,
        title=payload.title,
        images=payload.images,
        content=payload.content,
        liked=0,
        comments=0,
    )
    db.add(blog)
    db.commit()
    db.refresh(blog)

    try:
        follower_ids = db.scalars(select(Follow.user_id).where(Follow.follow_user_id == user.id)).all()
        if follower_ids:
            pipeline = redis_client.pipeline()
            published_at = int(time.time() * 1000)
            for follower_id in follower_ids:
                pipeline.zadd(f"feed:{follower_id}", {str(blog.id): published_at})
            pipeline.execute()
    except RedisError:
        # The post is committed. A future feed-repair job can safely backfill this cache.
        return fail("笔记已发布，但关注流同步失败")
    return ok(blog.id)


@router.put("/like/{blog_id}")
def toggle_like(
    blog_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    if db.get(Blog, blog_id) is None:
        return fail("博客不存在")
    key = f"blog:liked:{blog_id}"
    try:
        liked = redis_client.zscore(key, str(user.id)) is not None
        if liked:
            db.execute(
                update(Blog)
                .where(Blog.id == blog_id)
                .values(liked=func.greatest(func.coalesce(Blog.liked, 0) - 1, 0))
            )
            redis_client.zrem(key, str(user.id))
        else:
            db.execute(
                update(Blog)
                .where(Blog.id == blog_id)
                .values(liked=func.coalesce(Blog.liked, 0) + 1)
            )
            redis_client.zadd(key, {str(user.id): int(time.time() * 1000)})
        db.commit()
    except RedisError:
        db.rollback()
        return fail("点赞服务暂不可用")
    return ok()


@router.get("/likes/{blog_id}")
def blog_likes(blog_id: int, db: Session = Depends(get_db)) -> dict:
    try:
        user_ids = [int(value) for value in redis_client.zrange(f"blog:liked:{blog_id}", 0, 4)]
    except RedisError:
        return fail("点赞服务暂不可用")
    if not user_ids:
        return ok([])
    ordering = case({user_id: index for index, user_id in enumerate(user_ids)}, value=User.id)
    users = db.scalars(select(User).where(User.id.in_(user_ids)).order_by(ordering)).all()
    return ok([UserResponse.model_validate(user).model_dump(by_alias=True) for user in users])


@router.get("/of/follow")
def followed_blogs(
    lastId: int,
    offset: int = Query(default=0, ge=0),
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    try:
        items = redis_client.zrevrangebyscore(
            f"feed:{user.id}", max=lastId, min=0, start=offset, num=3, withscores=True
        )
    except RedisError:
        return fail("关注流服务暂不可用")
    if not items:
        return ok()

    ids = [int(blog_id) for blog_id, _ in items]
    min_time = int(items[-1][1])
    next_offset = sum(1 for _, score in items if int(score) == min_time)
    return ok({"list": blogs_by_ids(ids, db), "minTime": min_time, "offset": next_offset})
