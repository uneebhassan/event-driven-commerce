from datetime import datetime, timezone
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.events.schemas import OrderCreated
from app.infrastructure.database import get_db_session
from app.infrastructure.models import OrderModel, OutboxEventModel

from .schemas import CreateOrderRequest, OrderResponse

router = APIRouter()

ORDERS_EVENTS_TOPIC = "orders.events"


@router.post("/orders", response_model=OrderResponse)
async def create_order(
    request: CreateOrderRequest,
    session: AsyncSession = Depends(get_db_session),
) -> OrderResponse:
    order_id = uuid4()
    order = OrderModel(
        id=order_id,
        customer_id=request.customer_id,
        total_amount=request.total_amount,
        currency=request.currency,
    )

    event = OrderCreated(
        event_id=uuid4(),
        occurred_at=datetime.now(timezone.utc),
        order_id=order_id,
        customer_id=request.customer_id,
        total_amount=request.total_amount,
        currency=request.currency,
    )
    outbox_event = OutboxEventModel(
        id=uuid4(),
        topic=ORDERS_EVENTS_TOPIC,
        payload=event.model_dump_json(),
    )

    # Order row and outbox row land in the same transaction: either both are
    # committed, or neither is — the order is never persisted without a durable
    # record that OrderCreated still needs to reach Kafka (see OutboxPublisher).
    session.add(order)
    session.add(outbox_event)
    await session.commit()
    await session.refresh(order)

    return OrderResponse(
        id=order.id,
        customer_id=order.customer_id,
        total_amount=order.total_amount,
        currency=order.currency,
        status=order.status,
        created_at=order.created_at,
    )


@router.get("/orders", response_model=list[OrderResponse])
async def list_orders(
    session: AsyncSession = Depends(get_db_session),
) -> list[OrderModel]:
    result = await session.execute(
        select(OrderModel).order_by(OrderModel.created_at.desc()).limit(50)
    )
    return list(result.scalars().all())


@router.get("/orders/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: UUID,
    session: AsyncSession = Depends(get_db_session),
) -> OrderModel:
    order = await session.get(OrderModel, order_id)
    if order is None:
        raise HTTPException(status_code=404, detail="order not found")
    return order
