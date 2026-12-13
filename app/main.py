import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException, status
from sqlalchemy import text

from app.api.v1.payments import router as payments_router
from app.config import get_settings
from app.db import SessionFactory, engine
from app.logging import setup_logging
from app.messaging.broker import broker
from app.messaging.topology import declare_topology
from app.services.outbox_relay import OutboxRelay

settings = get_settings()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    setup_logging(settings.log_level)
    await broker.start()
    await declare_topology(broker)

    outbox_relay = OutboxRelay(
        session_factory=SessionFactory,
        broker=broker,
        batch_size=settings.outbox_batch_size,
        poll_interval_seconds=settings.outbox_poll_interval_seconds,
        publish_timeout_seconds=settings.outbox_publish_timeout_seconds,
    )
    relay_task = asyncio.create_task(outbox_relay.run(), name="outbox-relay")
    logger.info("API started")

    try:
        yield
    finally:
        relay_task.cancel()
        with suppress(asyncio.CancelledError):
            await relay_task
        await broker.stop()
        await engine.dispose()
        logger.info("API stopped")


app = FastAPI(
    title="Payments Service",
    version="1.0.0",
    description="Asynchronous payment processing service with Outbox, retries and DLQ.",
    lifespan=lifespan,
)
app.include_router(payments_router, prefix="/api/v1")


@app.get("/health", include_in_schema=False, tags=["system"])
async def health() -> dict[str, str]:
    async with SessionFactory() as session:
        await session.execute(text("SELECT 1"))

    if not await broker.ping(timeout=2):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="RabbitMQ is unavailable",
        )

    return {"status": "ok"}
