from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import settings
from app.consumers.order_created_consumer import OrderCreatedConsumer
from app.infrastructure.database import SessionLocal, engine
from app.infrastructure.kafka import KafkaEventPublisher, ensure_topics
from app.infrastructure.outbox import OutboxPublisher
from app.infrastructure.payment_gateway import SimulatedPaymentGateway
from app.infrastructure.repository import PaymentRepository

from .api.routes import router


@asynccontextmanager
async def lifespan(app: FastAPI):
    servers = settings.kafka_bootstrap_servers
    await ensure_topics(servers, [settings.orders_topic, settings.payments_topic])

    publisher = KafkaEventPublisher(servers)
    await publisher.start()

    outbox = OutboxPublisher(publisher)
    await outbox.start()

    repository = PaymentRepository(SessionLocal)
    app.state.repository = repository

    consumer = OrderCreatedConsumer(
        bootstrap_servers=servers,
        topic=settings.orders_topic,
        group_id=settings.consumer_group,
        payments_topic=settings.payments_topic,
        gateway=SimulatedPaymentGateway(settings.payment_failure_threshold),
        repository=repository,
    )
    await consumer.start()
    app.state.consumer = consumer
    try:
        yield
    finally:
        await consumer.stop()
        await outbox.stop()
        await publisher.stop()
        await engine.dispose()


app = FastAPI(
    title="Payment Service",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(router)


@app.get("/health")
async def health() -> dict[str, str]:
    running = app.state.consumer.running
    return {
        "status": "ok" if running else "degraded",
        "consumer": "running" if running else "stopped",
    }
