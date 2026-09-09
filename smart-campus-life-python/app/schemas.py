"""Pydantic 请求/响应模型：校验接口数据并兼容 Java 风格字段名。"""

from datetime import date, datetime
from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator


class ShopResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    type_id: int = Field(
        validation_alias=AliasChoices("typeId", "type_id"), serialization_alias="typeId"
    )
    images: str | None = None
    area: str | None = None
    address: str | None = None
    x: float | None = None
    y: float | None = None
    avg_price: int | None = Field(
        default=None,
        validation_alias=AliasChoices("avgPrice", "avg_price"),
        serialization_alias="avgPrice",
    )
    sold: int | None = None
    comments: int | None = None
    score: int | None = None
    open_hours: str | None = Field(
        default=None,
        validation_alias=AliasChoices("openHours", "open_hours"),
        serialization_alias="openHours",
    )
    distance: float | None = None


class VoucherResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    shop_id: int = Field(serialization_alias="shopId")
    title: str
    sub_title: str | None = Field(default=None, serialization_alias="subTitle")
    rules: str | None = None
    pay_value: int | None = Field(default=None, serialization_alias="payValue")
    actual_value: int | None = Field(default=None, serialization_alias="actualValue")
    type: int | None = None
    status: int | None = None
    stock: int | None = None
    begin_time: datetime | None = Field(default=None, serialization_alias="beginTime")
    end_time: datetime | None = Field(default=None, serialization_alias="endTime")


class LoginForm(BaseModel):
    phone: str
    code: str | None = None


class UserResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    nick_name: str | None = Field(default=None, serialization_alias="nickName")
    icon: str | None = None
    role: int = 0


class BlogResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    shop_id: int = Field(serialization_alias="shopId")
    user_id: int = Field(serialization_alias="userId")
    icon: str | None = None
    name: str | None = None
    is_like: bool | None = Field(default=None, serialization_alias="isLike")
    title: str
    images: str
    content: str
    liked: int | None = None
    comments: int | None = None
    create_time: datetime | None = Field(default=None, serialization_alias="createTime")
    update_time: datetime | None = Field(default=None, serialization_alias="updateTime")


class BlogCreate(BaseModel):
    shop_id: int = Field(validation_alias=AliasChoices("shopId", "shop_id"))
    title: str = Field(min_length=1, max_length=255)
    images: str = Field(min_length=1, max_length=2048)
    content: str = Field(min_length=1, max_length=2048)


class BlogCommentCreate(BaseModel):
    blog_id: int = Field(validation_alias=AliasChoices("blogId", "blog_id"))
    parent_id: int = Field(
        default=0, ge=0, validation_alias=AliasChoices("parentId", "parent_id")
    )
    answer_id: int = Field(
        default=0, ge=0, validation_alias=AliasChoices("answerId", "answer_id")
    )
    content: str = Field(min_length=1, max_length=255)

    @field_validator("content")
    @classmethod
    def content_cannot_be_blank(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("评论内容不能为空")
        return value


class BlogCommentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    user_id: int = Field(serialization_alias="userId")
    blog_id: int = Field(serialization_alias="blogId")
    parent_id: int = Field(serialization_alias="parentId")
    answer_id: int = Field(serialization_alias="answerId")
    content: str
    liked: int | None = None
    name: str | None = None
    icon: str | None = None
    create_time: datetime | None = Field(default=None, serialization_alias="createTime")


class MyVoucherResponse(BaseModel):
    order_id: int = Field(serialization_alias="orderId")
    voucher_id: int = Field(serialization_alias="voucherId")
    shop_id: int | None = Field(default=None, serialization_alias="shopId")
    shop_name: str | None = Field(default=None, serialization_alias="shopName")
    title: str
    sub_title: str | None = Field(default=None, serialization_alias="subTitle")
    pay_value: int | None = Field(default=None, serialization_alias="payValue")
    actual_value: int | None = Field(default=None, serialization_alias="actualValue")
    type: int | None = None
    voucher_status: int = Field(serialization_alias="voucherStatus")
    order_status: int | None = Field(default=None, serialization_alias="orderStatus")
    begin_time: datetime | None = Field(default=None, serialization_alias="beginTime")
    end_time: datetime | None = Field(default=None, serialization_alias="endTime")
    received_at: datetime | None = Field(default=None, serialization_alias="receivedAt")


class ShopTypeResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str | None = None
    icon: str | None = None
    sort: int | None = None


class ShopUpdate(BaseModel):
    id: int | None = None
    name: str | None = None
    type_id: int | None = Field(default=None, validation_alias=AliasChoices("typeId", "type_id"))
    images: str | None = None
    area: str | None = None
    address: str | None = None
    x: float | None = None
    y: float | None = None
    avg_price: int | None = Field(default=None, validation_alias=AliasChoices("avgPrice", "avg_price"))
    sold: int | None = None
    comments: int | None = None
    score: int | None = None
    open_hours: str | None = Field(
        default=None, validation_alias=AliasChoices("openHours", "open_hours")
    )


class ShopAdminCreate(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    type_id: int = Field(validation_alias=AliasChoices("typeId", "type_id"))
    images: str = Field(min_length=1, max_length=2048)
    area: str | None = None
    address: str = Field(min_length=1, max_length=255)
    x: float
    y: float
    avg_price: int | None = Field(
        default=None, ge=0, validation_alias=AliasChoices("avgPrice", "avg_price")
    )
    sold: int = Field(ge=0)
    comments: int = Field(ge=0)
    score: int = Field(ge=0, le=50)
    open_hours: str | None = Field(
        default=None, validation_alias=AliasChoices("openHours", "open_hours")
    )
    owner_id: int | None = Field(
        default=None, validation_alias=AliasChoices("ownerId", "owner_id")
    )


class UserManageResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    phone: str
    nick_name: str | None = Field(default=None, serialization_alias="nickName")
    icon: str | None = None
    role: int = 0


class UserInfoResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    user_id: int = Field(serialization_alias="userId")
    city: str | None = None
    introduce: str | None = None
    fans: int | None = None
    followee: int | None = None
    gender: bool | None = None
    birthday: date | None = None
    credits: int | None = None
    level: bool | None = None


class AgentChatRequest(BaseModel):
    message: str | None = None
    conversation_id: str | None = Field(
        default=None, validation_alias=AliasChoices("conversationId", "conversation_id")
    )
    x: float | None = None
    y: float | None = None


class AgentActionConfirmRequest(BaseModel):
    action_token: str = Field(validation_alias=AliasChoices("actionToken", "action_token"), min_length=16)


class AgentMemoryUpdateRequest(BaseModel):
    value: str = Field(min_length=1, max_length=120)


class AgentEvaluationRunRequest(BaseModel):
    case_ids: list[str] = Field(default_factory=list, validation_alias=AliasChoices("caseIds", "case_ids"))
    levels: list[str] = Field(default_factory=list)
    categories: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)
    repeat: int = Field(default=1, ge=1, le=10)


class HarnessReplayRequest(BaseModel):
    """An admin chooses whether a read-only replay may call the configured model."""

    mode: Literal["deterministic", "configured"] = "deterministic"


class VoucherBase(BaseModel):
    shop_id: int = Field(validation_alias=AliasChoices("shopId", "shop_id"))
    title: str = Field(min_length=1, max_length=255)
    sub_title: str | None = Field(
        default=None, validation_alias=AliasChoices("subTitle", "sub_title")
    )
    rules: str | None = Field(default=None, max_length=1024)
    pay_value: int = Field(ge=0, validation_alias=AliasChoices("payValue", "pay_value"))
    actual_value: int = Field(ge=0, validation_alias=AliasChoices("actualValue", "actual_value"))


class SeckillVoucherCreate(VoucherBase):
    stock: int = Field(ge=0)
    begin_time: datetime = Field(validation_alias=AliasChoices("beginTime", "begin_time"))
    end_time: datetime = Field(validation_alias=AliasChoices("endTime", "end_time"))


class VoucherEdit(BaseModel):
    title: str | None = Field(default=None, min_length=1, max_length=255)
    sub_title: str | None = Field(
        default=None, validation_alias=AliasChoices("subTitle", "sub_title")
    )
    rules: str | None = Field(default=None, max_length=1024)
    pay_value: int | None = Field(
        default=None, ge=0, validation_alias=AliasChoices("payValue", "pay_value")
    )
    actual_value: int | None = Field(
        default=None, ge=0, validation_alias=AliasChoices("actualValue", "actual_value")
    )
    stock: int | None = Field(default=None, ge=0)
    begin_time: datetime | None = Field(
        default=None, validation_alias=AliasChoices("beginTime", "begin_time")
    )
    end_time: datetime | None = Field(
        default=None, validation_alias=AliasChoices("endTime", "end_time")
    )
