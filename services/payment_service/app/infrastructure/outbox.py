import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import select

from app.infrastructure.database import SessionLocal
from app.infrastructure.kafka import KafkaEventPublisher
from app.infrastructure.models import OutboxEventModel

logger = logging.getLogger(__name__)


class OutboxPublisher:
    """Drains unpublished outbox rows to Kafka in the background.

    Decouples publishing from the consumer handler that created the row: a publish
    failure here just means this row is retried on the next tick, instead of being
    lost or blocking the consumer's offset progress.
    """

    def __init__(self, publisher: KafkaEventPublisher, poll_interval: float = 1.0) -> None:
        self.publisher = publisher
        self.poll_interval = poll_interval
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        while True:
            try:
                await self._publish_pending()
            except Exception:
                logger.exception("Outbox publish pass failed")
            await asyncio.sleep(self.poll_interval)

    async def _publish_pending(self) -> None:
        async with SessionLocal() as session:
            result = await session.execute(
                select(OutboxEventModel)
                .where(OutboxEventModel.published_at.is_(None))
                .order_by(OutboxEventModel.created_at)
                .limit(20)
            )
            events = result.scalars().all()

            for event in events:
                try:
                    await self.publisher.publish(event.topic, key=None, value=event.payload.encode("utf-8"))
                except Exception:
                    logger.exception(
                        "Failed to publish outbox event %s to %s; will retry", event.id, event.topic
                    )
                    break
                event.published_at = datetime.now(timezone.utc).replace(tzinfo=None)
                await session.commit()
