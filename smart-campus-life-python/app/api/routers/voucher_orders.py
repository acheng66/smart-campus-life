"""优惠券领取接口：普通券、秒杀受理、订单状态和我的优惠券。"""

from datetime import datetime

from fastapi import APIRouter, Depends
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.api.auth import current_user, redis_client
from app.api.result import fail, ok
from app.core.ids import RedisOrderIdGenerator
from app.core.seckill import reserve_order, status_key
from app.db import get_db
from app.models import SeckillVoucher, Shop, Voucher, VoucherOrder
from app.schemas import MyVoucherResponse, UserResponse

router = APIRouter(prefix="/voucher-order", tags=["voucher orders"])
id_generator = RedisOrderIdGenerator(redis_client)


@router.post("/receive/{voucher_id}")
def receive_voucher(
    voucher_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    voucher = db.get(Voucher, voucher_id)
    if voucher is None:
        return fail("优惠券不存在")
    if voucher.type != 0:
        return fail("该优惠券为秒杀券，请使用秒杀领取接口")
    if voucher.status != 1:
        return fail("优惠券当前不可领取")

    if db.scalar(
        select(VoucherOrder.id).where(
            VoucherOrder.user_id == user.id, VoucherOrder.voucher_id == voucher_id
        )
    ):
        return fail("不能重复领取")
    try:
        order_id = id_generator.next_id(db)
    except RedisError:
        return fail("订单服务暂不可用")
    order = VoucherOrder(
        id=order_id, user_id=user.id, voucher_id=voucher_id, pay_type=1, status=1
    )
    try:
        db.add(order)
        db.commit()
    except IntegrityError:
        db.rollback()
        return fail("不能重复领取")
    return ok(str(order.id))


@router.post("/seckill/{voucher_id}")
def seckill_voucher(
    voucher_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    voucher = db.get(Voucher, voucher_id)
    if voucher is None:
        return fail("优惠券不存在")
    if voucher.type != 1:
        return fail("该优惠券不是秒杀券")
    if voucher.status != 1:
        return fail("优惠券当前不可领取")
    seckill = db.get(SeckillVoucher, voucher_id)
    if seckill is None:
        return fail("秒杀券库存记录不存在")
    now = datetime.now()
    if now < seckill.begin_time:
        return fail("秒杀尚未开始")
    if now >= seckill.end_time:
        return fail("秒杀已结束")

    try:
        result = reserve_order(voucher_id, user.id, id_generator.next_id(db), seckill.stock)
    except RedisError:
        return fail("秒杀服务暂不可用，请重试查询领取结果")
    if result == "SOLD_OUT":
        return fail("库存不足")
    if result == "DUPLICATE":
        return fail("不能重复下单")
    return ok(result)


@router.get("/status/{order_id}")
def order_status(
    order_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    order = db.get(VoucherOrder, order_id)
    if order is not None:
        if order.user_id != user.id:
            return fail("订单不存在")
        return ok({"orderId": str(order_id), "state": "SUCCEEDED"})
    try:
        status = redis_client.hgetall(status_key(order_id))
    except RedisError:
        return fail("订单状态服务暂不可用")
    if not status or status.get("userId") != str(user.id):
        return fail("订单不存在或状态已过期")
    return ok({"orderId": str(order_id), "state": status["state"], "error": status.get("error", "")})


@router.get("/for-voucher/{voucher_id}")
def order_for_voucher(
    voucher_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    """Recover the result when the acceptance response was lost in transit."""
    existing = db.scalar(select(VoucherOrder.id).where(
        VoucherOrder.user_id == user.id, VoucherOrder.voucher_id == voucher_id
    ))
    if existing is not None:
        return ok({"orderId": str(existing), "state": "SUCCEEDED"})
    try:
        pending = redis_client.hget(f"seckill:requests:{voucher_id}", str(user.id))
    except RedisError:
        return fail("订单状态服务暂不可用")
    return order_status(int(pending), user, db) if pending else ok(None)


@router.get("/my")
def my_vouchers(user: UserResponse = Depends(current_user), db: Session = Depends(get_db)) -> dict:
    raw_orders = db.scalars(
        select(VoucherOrder)
        .where(VoucherOrder.user_id == user.id)
        .order_by(VoucherOrder.create_time.desc())
    ).all()
    latest_orders: dict[int, VoucherOrder] = {}
    for order in raw_orders:
        latest_orders.setdefault(order.voucher_id, order)
    orders = list(latest_orders.values())
    if not orders:
        return ok([])

    voucher_ids = [order.voucher_id for order in orders]
    vouchers = {item.id: item for item in db.scalars(select(Voucher).where(Voucher.id.in_(voucher_ids)))}
    shop_ids = [item.shop_id for item in vouchers.values() if item.shop_id is not None]
    shops = {item.id: item for item in db.scalars(select(Shop).where(Shop.id.in_(shop_ids)))} if shop_ids else {}
    seckill = {
        item.voucher_id: item
        for item in db.scalars(select(SeckillVoucher).where(SeckillVoucher.voucher_id.in_(voucher_ids)))
    }

    result = []
    for order in orders:
        voucher = vouchers.get(order.voucher_id)
        if voucher is None:
            item = MyVoucherResponse(
                order_id=order.id,
                voucher_id=order.voucher_id,
                title="优惠券已不可用",
                voucher_status=3,
                order_status=order.status,
                received_at=order.create_time,
            )
        else:
            shop = shops.get(voucher.shop_id)
            seckill_voucher = seckill.get(voucher.id)
            item = MyVoucherResponse(
                order_id=order.id,
                voucher_id=order.voucher_id,
                shop_id=voucher.shop_id,
                shop_name=shop.name if shop else None,
                title=voucher.title,
                sub_title=voucher.sub_title,
                pay_value=voucher.pay_value,
                actual_value=voucher.actual_value,
                type=voucher.type,
                voucher_status=voucher.status or 3,
                order_status=order.status,
                begin_time=seckill_voucher.begin_time if seckill_voucher else None,
                end_time=seckill_voucher.end_time if seckill_voucher else None,
                received_at=order.create_time,
            )
        result.append({**item.model_dump(by_alias=True), "orderId": str(order.id)})
    return ok(result)
