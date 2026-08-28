from datetime import datetime

from fastapi import APIRouter, Depends
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.api.auth import current_user, redis_client
from app.api.result import fail, ok
from app.core.config import get_settings
from app.core.ids import SnowflakeIdGenerator
from app.core.messaging import MessagePublishError, publish_seckill_order
from app.db import get_db
from app.models import SeckillVoucher, Shop, Voucher, VoucherOrder
from app.schemas import MyVoucherResponse, UserResponse

router = APIRouter(prefix="/voucher-order", tags=["voucher orders"])
id_generator = SnowflakeIdGenerator(get_settings().worker_node_id)

SECKILL_RESERVE_SCRIPT = """
local stock = redis.call('get', KEYS[1])
if not stock then return 3 end
if tonumber(stock) <= 0 then return 1 end
if redis.call('sismember', KEYS[2], ARGV[1]) == 1 then return 2 end
redis.call('decr', KEYS[1])
redis.call('sadd', KEYS[2], ARGV[1])
return 0
"""
SECKILL_COMPENSATE_SCRIPT = """
if redis.call('srem', KEYS[2], ARGV[1]) == 1 then
  redis.call('incr', KEYS[1])
end
return 0
"""
reserve_seckill = redis_client.register_script(SECKILL_RESERVE_SCRIPT)
compensate_seckill = redis_client.register_script(SECKILL_COMPENSATE_SCRIPT)


def seckill_stock_key(voucher_id: int) -> str:
    return f"seckill:stock:{voucher_id}"


def seckill_order_key(voucher_id: int) -> str:
    return f"seckill:order:{voucher_id}"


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
    order = VoucherOrder(
        id=id_generator.next_id(), user_id=user.id, voucher_id=voucher_id, pay_type=1, status=1
    )
    try:
        db.add(order)
        db.commit()
    except IntegrityError:
        db.rollback()
        return fail("不能重复领取")
    return ok(order.id)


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

    stock_key = seckill_stock_key(voucher_id)
    order_key = seckill_order_key(voucher_id)
    try:
        # Redis may be evicted or newly deployed. The database's remaining stock is safe to hydrate.
        redis_client.set(stock_key, max(seckill.stock, 0), nx=True)
        result = int(reserve_seckill(keys=[stock_key, order_key], args=[str(user.id)]))
    except RedisError:
        return fail("秒杀服务暂不可用")
    if result == 1:
        return fail("库存不足")
    if result == 2:
        return fail("不能重复下单")
    if result != 0:
        return fail("秒杀库存初始化失败")

    try:
        order_id = id_generator.next_id()
        publish_seckill_order({"orderId": order_id, "userId": user.id, "voucherId": voucher_id})
    except MessagePublishError:
        try:
            compensate_seckill(keys=[stock_key, order_key], args=[str(user.id)])
        except RedisError:
            pass
        return fail("秒杀订单排队服务暂不可用，请稍后重试")
    return ok(order_id)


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
        result.append(item.model_dump(by_alias=True))
    return ok(result)
