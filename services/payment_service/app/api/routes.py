from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request

from app.infrastructure.models import PaymentModel
from app.infrastructure.repository import PaymentRepository

from .schemas import PaymentResponse

router = APIRouter()


def get_repository(request: Request) -> PaymentRepository:
    return request.app.state.repository


@router.get("/payments/{order_id}", response_model=PaymentResponse)
async def get_payment(
    order_id: UUID,
    repository: PaymentRepository = Depends(get_repository),
) -> PaymentModel:
    payment = await repository.get_by_order_id(order_id)
    if payment is None:
        raise HTTPException(status_code=404, detail="payment not found")
    return payment
