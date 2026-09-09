"""店铺分类接口：读取分类列表并维护 Redis 缓存。"""

import json

from fastapi import APIRouter, Depends
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.result import ok
from app.api.auth import redis_client
from app.db import get_db
from app.models import ShopType
from app.schemas import ShopTypeResponse

router = APIRouter(prefix="/shop-type", tags=["shop types"])
CACHE_KEY = "cache:shop:type:v2"
CACHE_TTL_SECONDS = 30 * 60


def _decode_cached_types(values: list[str]) -> list[dict] | None:
    """Decode the JSON-per-list-item format written by the Java implementation."""
    if not values:
        return None
    try:
        return [ShopTypeResponse.model_validate(json.loads(value)).model_dump() for value in values]
    except (TypeError, ValueError):
        return None


def _serialize_type(item: ShopType) -> dict:
    return ShopTypeResponse.model_validate(item).model_dump()


@router.get("/list")
def list_shop_types(db: Session = Depends(get_db)) -> dict:
    try:
        if cached := _decode_cached_types(redis_client.lrange(CACHE_KEY, 0, -1)):
            return ok(cached)
    except RedisError:
        pass

    types = db.scalars(
        select(ShopType).order_by(ShopType.sort.is_(None), ShopType.sort.asc(), ShopType.id.asc())
    ).all()
    data = [_serialize_type(item) for item in types]
    if data:
        try:
            pipeline = redis_client.pipeline()
            pipeline.delete(CACHE_KEY)
            pipeline.rpush(CACHE_KEY, *(json.dumps(item, ensure_ascii=False, default=str) for item in data))
            pipeline.expire(CACHE_KEY, CACHE_TTL_SECONDS)
            pipeline.execute()
        except RedisError:
            pass
    return ok(data)
