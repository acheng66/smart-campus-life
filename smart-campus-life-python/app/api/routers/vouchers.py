"""商家优惠券管理接口：创建、修改、上下架和删除优惠券。"""

from fastapi import APIRouter, Depends
from redis.exceptions import RedisError
from sqlalchemy import delete, select, update
from sqlalchemy.orm import Session

from app.api.auth import current_user, redis_client
from app.api.result import ok
from app.db import get_db
from app.models import SeckillVoucher, Shop, Voucher, VoucherOrder
from app.schemas import SeckillVoucherCreate, UserResponse, VoucherBase, VoucherEdit, VoucherResponse

router = APIRouter(prefix="/voucher", tags=["vouchers"])


def fail(message: str) -> dict:
    return {"success": False, "errorMsg": message, "data": None, "total": None}


def can_manage_shop(shop_id: int, user: UserResponse, db: Session) -> str | None:
    shop = db.get(Shop, shop_id)
    if shop is None:
        return "店铺不存在"
    if user.role == 1:
        return None
    if user.role == 2 and shop.owner_id == user.id:
        return None
    return "无权管理该店铺的优惠券"


def sync_seckill_cache(voucher_id: int, stock: int | None) -> None:
    try:
        redis_client.set(f"seckill:stock:{voucher_id}", max(stock or 0, 0))
    except RedisError:
        # The order endpoint safely rehydrates a missing key from the database.
        pass


@router.get("/list/{shop_id}")
def list_shop_vouchers(shop_id: int, db: Session = Depends(get_db)) -> dict:
    statement = (
        select(Voucher, SeckillVoucher)
        .outerjoin(SeckillVoucher, Voucher.id == SeckillVoucher.voucher_id)
        .where(Voucher.shop_id == shop_id)
    )
    vouchers = []
    for voucher, seckill in db.execute(statement).all():
        item = VoucherResponse.model_validate(voucher).model_dump(by_alias=True)
        if seckill:
            # The legacy Vue frontend reads Java-style camelCase fields.  Updating
            # the snake_case names here left beginTime/endTime as null, causing it
            # to treat valid seckill vouchers as expired and hide them.
            stock = seckill.stock
            try:
                if (cached_stock := redis_client.get(f"seckill:stock:{voucher.id}")) is not None:
                    stock = max(int(cached_stock), 0)
            except (RedisError, ValueError):
                # The MySQL stock is the durable fallback during a cache outage.
                pass
            item.update(stock=stock, beginTime=seckill.begin_time, endTime=seckill.end_time)
        vouchers.append(item)
    return ok(vouchers)


@router.post("")
def create_voucher(
    payload: VoucherBase,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    permission_error = can_manage_shop(payload.shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    voucher = Voucher(**payload.model_dump(), type=0, status=1)
    db.add(voucher)
    db.commit()
    db.refresh(voucher)
    return ok(voucher.id)


@router.post("/seckill")
def create_seckill_voucher(
    payload: SeckillVoucherCreate,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    permission_error = can_manage_shop(payload.shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    if payload.begin_time >= payload.end_time:
        return fail("秒杀券开始时间必须早于结束时间")
    voucher = Voucher(
        **payload.model_dump(exclude={"stock", "begin_time", "end_time"}), type=1, status=1
    )
    db.add(voucher)
    db.flush()
    seckill = SeckillVoucher(
        voucher_id=voucher.id,
        stock=payload.stock,
        begin_time=payload.begin_time,
        end_time=payload.end_time,
    )
    db.add(seckill)
    db.commit()
    sync_seckill_cache(voucher.id, payload.stock)
    return ok(voucher.id)


@router.put("/{voucher_id}")
def update_voucher(
    voucher_id: int,
    payload: VoucherEdit,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    voucher = db.get(Voucher, voucher_id)
    if voucher is None:
        return fail("优惠券不存在")
    permission_error = can_manage_shop(voucher.shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    changes = payload.model_dump(
        exclude={"stock", "begin_time", "end_time"}, exclude_unset=True
    )
    if changes:
        db.execute(update(Voucher).where(Voucher.id == voucher_id).values(**changes))
    if voucher.type == 1:
        seckill = db.get(SeckillVoucher, voucher_id)
        if seckill is None:
            db.rollback()
            return fail("秒杀券库存记录不存在")
        stock_changes = payload.model_dump(include={"stock", "begin_time", "end_time"}, exclude_unset=True)
        begin_time = stock_changes.get("begin_time", seckill.begin_time)
        end_time = stock_changes.get("end_time", seckill.end_time)
        if begin_time >= end_time:
            db.rollback()
            return fail("秒杀券开始时间必须早于结束时间")
        if stock_changes:
            db.execute(
                update(SeckillVoucher).where(SeckillVoucher.voucher_id == voucher_id).values(**stock_changes)
            )
    db.commit()
    if voucher.type == 1 and payload.stock is not None and voucher.status == 1:
        sync_seckill_cache(voucher_id, payload.stock)
    return ok()


@router.put("/{voucher_id}/status/{status}")
def change_voucher_status(
    voucher_id: int,
    status: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    if status not in {1, 2, 3}:
        return fail("状态值仅支持 1（上架）、2（下架）、3（过期）")
    voucher = db.get(Voucher, voucher_id)
    if voucher is None:
        return fail("优惠券不存在")
    permission_error = can_manage_shop(voucher.shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    db.execute(update(Voucher).where(Voucher.id == voucher_id).values(status=status))
    db.commit()
    if voucher.type == 1:
        try:
            if status == 1:
                seckill = db.get(SeckillVoucher, voucher_id)
                sync_seckill_cache(voucher_id, seckill.stock if seckill else 0)
            else:
                redis_client.delete(f"seckill:stock:{voucher_id}")
        except RedisError:
            pass
    return ok()


@router.delete("/{voucher_id}")
def delete_voucher(
    voucher_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    voucher = db.get(Voucher, voucher_id)
    if voucher is None:
        return fail("优惠券不存在")
    permission_error = can_manage_shop(voucher.shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    if db.scalar(select(VoucherOrder.id).where(VoucherOrder.voucher_id == voucher_id).limit(1)):
        return fail("该优惠券已有领取记录，请下架而不要删除")
    if voucher.type == 1:
        db.execute(delete(SeckillVoucher).where(SeckillVoucher.voucher_id == voucher_id))
    db.execute(delete(Voucher).where(Voucher.id == voucher_id))
    db.commit()
    if voucher.type == 1:
        try:
            redis_client.delete(f"seckill:stock:{voucher_id}", f"seckill:order:{voucher_id}")
        except RedisError:
            pass
    return ok()
