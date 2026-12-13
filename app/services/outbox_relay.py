import asyncio
import logging
from datetime import UTC, datetime

from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.messaging.topology import PAYMENTS_EXCHANGE, PAYMENTS_ROUTING_KEY
from app.models import Outbox
from app.services.payment_service import PAYMENT_CREATED_EVENT

logger = logging.getLogger(__name__)


class OutboxRelay:
    """Publishes pending outbox events to RabbitMQ.

    Rows are locked with ``FOR UPDATE SKIP LOCKED`` so multiple API workers
    can safely run the relay concurrently. The publisher waits for a broker
    confirm before marking an event as published.
    """

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        broker: RabbitBroker,
        batch_size: int,
        poll_interval_seconds: float,
        publish_timeout_seconds: float,
    ) -> None:
        self._session_factory = session_factory
        self._broker = broker
        self._batch_size = batch_size
        self._poll_interval = poll_interval_seconds
        self._publish_timeout = publish_timeout_seconds

    async def run(self) -> None:
        logger.info("Outbox relay started (poll interval %.2fs)", self._poll_interval)
        try:
            while True:
                published = 0
                try:
                    published = await self.publish_pending()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Outbox relay iteration failed")

                if published == 0:
                    await asyncio.sleep(self._poll_interval)
        except asyncio.CancelledError:
            logger.info("Outbox relay stopped")
            raise

    async def publish_pending(self) -> int:
        """Publish a batch of pending events; return how many were published."""
        async with self._session_factory() as session, session.begin():
            result = await session.scalars(
                select(Outbox)
                .where(Outbox.published_at.is_(None))
                .order_by(Outbox.created_at)
                .limit(self._batch_size)
                .with_for_update(skip_locked=True)
            )
            events = list(result.all())
            published = 0

            for outbox_event in events:
                if outbox_event.event_type != PAYMENT_CREATED_EVENT:
                    logger.warning(
                        "Skipping outbox event %s with unknown type %r",
                        outbox_event.id,
                        outbox_event.event_type,
                    )
                    outbox_event.attempts += 1
                    outbox_event.last_error = f"Unknown event type: {outbox_event.event_type}"
                    continue

                try:
                    await self._broker.publish(
                        outbox_event.payload,
                        exchange=PAYMENTS_EXCHANGE,
                        routing_key=PAYMENTS_ROUTING_KEY,
                        persist=True,
                        message_id=str(outbox_event.id),
                        timeout=self._publish_timeout,
                        headers={"x-outbox-id": str(outbox_event.id)},
                    )
                except Exception as exc:
                    outbox_event.attempts += 1
                    outbox_event.last_error = str(exc)[:1000]
                    logger.exception("Failed to publish outbox event %s", outbox_event.id)
                    break

                outbox_event.published_at = datetime.now(UTC)
                published += 1

        if published:
            logger.info("Published %d outbox event(s)", published)
        return published
