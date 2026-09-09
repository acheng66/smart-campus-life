"""管理员接口：管理用户角色、店铺资料和商家归属。"""

from math import ceil

from fastapi import APIRouter, Depends, HTTPException, Query
from redis.exceptions import RedisError
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.api.auth import current_user, revoke_user_tokens
from app.api.result import fail, ok
from app.api.routers.shops import update_shop
from app.db import get_db
from app.models import Shop, User
from app.schemas import ShopAdminCreate, ShopUpdate, UserManageResponse, UserResponse

router = APIRouter(prefix="/admin", tags=["administration"])
PAGE_SIZE = 20


def require_admin(user: UserResponse = Depends(current_user)) -> UserResponse:
    if user.role != 1:
        raise HTTPException(status_code=403, detail="仅管理员可以访问")
    return user


@router.get("/users")
def list_users(
    phone: str | None = None,
    current: int = Query(default=1, ge=1),
    _: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    filters = [User.phone.like(f"%{phone}%")] if phone else []
    total = db.scalar(select(func.count()).select_from(User).where(*filters)) or 0
    users = db.scalars(
        select(User).where(*filters).order_by(User.id).offset((current - 1) * PAGE_SIZE).limit(PAGE_SIZE)
    ).all()
    return ok(
        {
            "records": [UserManageResponse.model_validate(item).model_dump(by_alias=True) for item in users],
            "total": total,
            "size": PAGE_SIZE,
            "current": current,
            "pages": ceil(total / PAGE_SIZE) if total else 0,
        }
    )


@router.put("/users/{user_id}/role/{role}")
def change_user_role(
    user_id: int,
    role: int,
    admin: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    if role not in {0, 1}:
        return fail("角色仅支持 0（学生）、1（管理员）；商家由店铺分配时自动设置")
    target = db.get(User, user_id)
    if target is None:
        return fail("用户不存在")
    if admin.id == user_id and role != 1:
        return fail("不能撤销自己的管理员身份")
    if target.role == 1 and role != 1:
        admin_count = db.scalar(select(func.count()).select_from(User).where(User.role == 1)) or 0
        if admin_count <= 1:
            return fail("系统至少需要保留一名管理员")
    db.execute(update(User).where(User.id == user_id).values(role=role))
    if role != 2:
        db.execute(update(Shop).where(Shop.owner_id == user_id).values(owner_id=None))
    db.commit()
    try:
        revoke_user_tokens(user_id)
    except RedisError:
        return fail("角色已更新，但登录令牌撤销失败")
    return ok()


@router.post("/shops")
def create_shop(
    payload: ShopAdminCreate,
    _: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    if payload.owner_id is not None:
        owner = db.get(User, payload.owner_id)
        if owner is None or owner.role == 1:
            return fail("归属商家不存在或角色更新失败")
        db.execute(update(User).where(User.id == owner.id).values(role=2))
    shop = Shop(**payload.model_dump())
    db.add(shop)
    db.commit()
    db.refresh(shop)
    return ok(shop.id)


@router.put("/shops/{shop_id}")
def admin_update_shop(
    shop_id: int,
    payload: ShopUpdate,
    admin: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    return update_shop(payload.model_copy(update={"id": shop_id}), admin, db)


@router.put("/shops/{shop_id}/owner/{user_id}")
def assign_shop_owner(
    shop_id: int,
    user_id: int,
    _: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    shop = db.get(Shop, shop_id)
    user = db.get(User, user_id)
    if shop is None:
        return fail("店铺不存在")
    if user is None or user.role == 1:
        return fail("用户不存在或角色更新失败")
    db.execute(update(User).where(User.id == user_id).values(role=2))
    db.execute(update(Shop).where(Shop.id == shop_id).values(owner_id=user_id))
    db.commit()
    try:
        revoke_user_tokens(user_id)
    except RedisError:
        return fail("店铺归属已更新，但登录令牌撤销失败")
    return ok()


@router.delete("/shops/{shop_id}/owner")
def clear_shop_owner(
    shop_id: int,
    _: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    if db.get(Shop, shop_id) is None:
        return fail("店铺不存在")
    db.execute(update(Shop).where(Shop.id == shop_id).values(owner_id=None))
    db.commit()
    return ok()
