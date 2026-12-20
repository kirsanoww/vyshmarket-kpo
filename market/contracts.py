from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Query
from pydantic import BaseModel, ConfigDict, Field

UserId = Annotated[str, Field(min_length=1, max_length=64, pattern=r"^\S+$")]
User = Annotated[
    UserId, Query(description="Идентификатор пользователя", examples=["student1"])
]
REQUESTS = "payment.requests"
RESULTS = "payment.results"


class Amount(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    amount: Decimal = Field(
        gt=0,
        max_digits=12,
        decimal_places=2,
        allow_inf_nan=False,
        examples=["120.50"],
        description="Сумма в рублях, до двух знаков после точки",
    )

    @property
    def cents(self) -> int:
        return int(self.amount * 100)


class NewOrder(Amount):
    description: str = Field(min_length=1, max_length=300, examples=["Блокнот"])


class Order(BaseModel):
    id: UUID
    user_id: UserId
    amount: Decimal
    description: str
    status: Literal["NEW", "FINISHED", "CANCELLED"]


class Account(BaseModel):
    user_id: UserId
    balance: Decimal


class PaymentRequest(BaseModel):
    order_id: UUID
    user_id: UserId
    cents: int = Field(strict=True, gt=0, le=999_999_999_999)


class PaymentResult(BaseModel):
    order_id: UUID
    status: Literal["FINISHED", "CANCELLED"]


def rubles(cents: int) -> Decimal:
    return Decimal(cents).scaleb(-2)
