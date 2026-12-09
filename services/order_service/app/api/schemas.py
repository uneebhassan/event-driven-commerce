from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class CreateOrderRequest(BaseModel):
    customer_id: UUID
    total_amount: Decimal = Field(gt=0)
    currency: str = "EUR"


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    customer_id: UUID
    total_amount: Decimal
    currency: str
    status: str
    created_at: datetime