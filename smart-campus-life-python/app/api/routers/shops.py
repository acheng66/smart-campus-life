"""店铺接口：详情、名称/分类/附近搜索及商家资料编辑。"""

import json
import random

from fastapi import APIRouter, Depends, Query
from redis.exceptions import RedisError
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.api.auth import current_user, redis_client
from app.api.result import fail, ok
from app.db import get_db
from app.models import Shop
from app.schemas import ShopResponse, ShopUpdate, UserResponse

router = APIRouter(prefix="/shop", tags=["shops"])
PAGE_SIZE = 10
SHOP_CACHE_TTL_SECONDS = 30 * 60
SHOP_CACHE_JITTER_SECONDS = 5 * 60
NULL_CACHE_TTL_SECONDS = 2 * 60


def _shop_cache_key(shop_id: int) -> str:
    return f"cache:shop:{shop_id}"


def _decode_shop_cache(raw: str) -> dict | None:
    """Accept both the existing Java camelCase JSON and Python cache JSON."""
    try:
        return ShopResponse.model_validate(json.loads(raw)).model_dump(by_alias=True)
    except (TypeError, ValueError):
        return None


def _serialize_shop(shop: Shop) -> dict:
    return ShopResponse.model_validate(shop).model_dump(by_alias=True)


@router.get("/of/type")
def list_by_type(
    typeId: int,  # Keep Java-compatible query names during the cutover.
    current: int = Query(default=1, ge=1),
    x: float | None = Query(default=None, ge=-180, le=180, description="经度"),
    y: float | None = Query(default=None, ge=-90, le=90, description="纬度"),
    db: Session = Depends(get_db),
) -> dict:
    # Match the Java endpoint: coordinates enable a nearby search, otherwise use normal paging.
    # ST_Distance_Sphere is available in MySQL 8 and returns meters, which is what the frontend uses.
    if x is not None and y is not None:
        distance = func.ST_Distance_Sphere(func.Point(Shop.x, Shop.y), func.Point(x, y)).label(
            "distance"
        )
        rows = db.execute(
            select(Shop, distance)
            .where(Shop.type_id == typeId, distance <= 5_000)
            .order_by(distance.asc(), Shop.id.asc())
            .offset((current - 1) * PAGE_SIZE)
            .limit(PAGE_SIZE)
        ).all()
        return ok(
            [
                ShopResponse.model_validate(shop)
                .model_copy(update={"distance": round(float(distance_in_meters), 2)})
                .model_dump(by_alias=True)
                for shop, distance_in_meters in rows
            ]
        )

    statement = (
        select(Shop)
        .where(Shop.type_id == typeId)
        .offset((current - 1) * PAGE_SIZE)
        .limit(PAGE_SIZE)
    )
    shops = db.scalars(statement).all()
    return ok([_serialize_shop(shop) for shop in shops])


@router.get("/of/name")
def list_by_name(
    name: str | None = None,
    current: int = Query(default=1, ge=1),
    db: Session = Depends(get_db),
) -> dict:
    statement = select(Shop)
    if name:
        statement = statement.where(Shop.name.like(f"%{name}%"))
    shops = db.scalars(statement.offset((current - 1) * PAGE_SIZE).limit(PAGE_SIZE)).all()
    return ok([_serialize_shop(shop) for shop in shops])


@router.get("/{shop_id}")
def get_shop(shop_id: int, db: Session = Depends(get_db)) -> dict:
    key = _shop_cache_key(shop_id)
    try:
        cached = redis_client.get(key)
        if cached == "":
            return fail("店铺不存在！")
        if cached:
            if decoded := _decode_shop_cache(cached):
                return ok(decoded)
    except RedisError:
        # A cache outage must not take down shop detail reads.
        pass

    shop = db.get(Shop, shop_id)
    if shop is None:
        try:
            redis_client.setex(key, NULL_CACHE_TTL_SECONDS, "")
        except RedisError:
            pass
        return fail("店铺不存在！")
    data = _serialize_shop(shop)
    try:
        redis_client.setex(
            key,
            SHOP_CACHE_TTL_SECONDS + random.randint(0, SHOP_CACHE_JITTER_SECONDS),
            json.dumps(data, ensure_ascii=False, default=str),
        )
    except RedisError:
        pass
    return ok(data)


@router.get("/manage/mine")
def manageable_shops(
    user: UserResponse = Depends(current_user), db: Session = Depends(get_db)
) -> dict:
    if user.role == 1:
        shops = db.scalars(select(Shop).order_by(Shop.id)).all()
    elif user.role == 2:
        shops = db.scalars(select(Shop).where(Shop.owner_id == user.id).order_by(Shop.id)).all()
    else:
        return fail("没有店铺管理权限")
    return ok([_serialize_shop(shop) for shop in shops])


@router.put("")
def update_shop(
    payload: ShopUpdate,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    if payload.id is None:
        return fail("店铺id不能为空")
    shop = db.get(Shop, payload.id)
    if shop is None:
        return fail("店铺不存在")
    is_admin = user.role == 1
    is_owner = user.role == 2 and shop.owner_id == user.id
    if not is_admin and not is_owner:
        return fail("无权修改该店铺")
    changes = payload.model_dump(exclude={"id"}, exclude_unset=True)
    if changes:
        db.execute(update(Shop).where(Shop.id == shop.id).values(**changes))
        db.commit()
    try:
        redis_client.delete(_shop_cache_key(shop.id))
    except RedisError:
        # A stale cached detail expires naturally if Redis cannot be reached here.
        pass
    return ok()
