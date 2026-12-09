from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import settings
from app.infrastructure.kafka import KafkaEventPublisher, ensure_topics
from app.infrastructure.outbox import OutboxPublisher

from .api.routes import ORDERS_EVENTS_TOPIC, router


@asynccontextmanager
async def lifespan(app: FastAPI):
    await ensure_topics(settings.kafka_bootstrap_servers, [ORDERS_EVENTS_TOPIC])
    publisher = KafkaEventPublisher(settings.kafka_bootstrap_servers)
    await publisher.start()

    outbox = OutboxPublisher(publisher)
    await outbox.start()

    try:
        yield
    finally:
        await outbox.stop()
        await publisher.stop()


app = FastAPI(
    title="Order Service",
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
    return {"status": "ok"}
