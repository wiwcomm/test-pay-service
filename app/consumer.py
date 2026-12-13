import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import httpx
from faststream import AckPolicy, FastStream
from faststream.rabbit import RabbitMessage

from app.config import get_settings
from app.db import SessionFactory
from app.logging import setup_logging
from app.messaging.broker import broker
from app.messaging.topology import (
    DEAD_LETTER_EXCHANGE,
    DEAD_LETTER_ROUTING_KEY,
    MAX_MESSAGE_ATTEMPTS,
    PAYMENTS_EXCHANGE,
    PAYMENTS_QUEUE,
    RETRY_DELAYS_MS,
    declare_topology,
    retry_queue_for_attempt,
)
from app.models import Currency, Payment, PaymentStatus
from app.schemas import PaymentEvent, WebhookPayload
from app.services.gateway import GatewayEmulator
from app.services.webhook import WebhookSender

settings = get_settings()
logger = logging.getLogger(__name__)

_http_client: httpx.AsyncClient | None = None

_gateway = GatewayEmulator(
    delay_min_seconds=settings.processing_delay_min_seconds,
    delay_max_seconds=settings.processing_delay_max_seconds,
    success_rate=settings.processing_success_rate,
)


@asynccontextmanager
async def lifespan() -> AsyncIterator[None]:
    global _http_client  # noqa: PLW0603

    setup_logging(settings.log_level)
    async with httpx.AsyncClient() as client:
        _http_client = client
        try:
            yield
        finally:
            _http_client = None


async def declare_topology_on_startup() -> None:
    await declare_topology(broker)


app = FastStream(
    broker,
    lifespan=lifespan,
    after_startup=(declare_topology_on_startup,),
)


@broker.subscriber(
    queue=PAYMENTS_QUEUE,
    exchange=PAYMENTS_EXCHANGE,
    ack_policy=AckPolicy.REJECT_ON_ERROR,
)
async def handle_payment_event(event: PaymentEvent, message: RabbitMessage) -> None:
    attempt = attempt_number(message)
    logger.info(
        "Received %s for payment %s (attempt %d/%d, event %s)",
        event.event_type,
        event.payment_id,
        attempt,
        MAX_MESSAGE_ATTEMPTS,
        event.event_id,
    )

    try:
        await process_payment(event)
    except Exception as exc:  # noqa: BLE001 - deliver the failure to retry/DLQ logic
        await retry_or_dead_letter(event, attempt, exc)


def attempt_number(message: RabbitMessage) -> int:
    raw_value = message.headers.get("x-retry-count", 0)
    try:
        retry_count = int(raw_value)
    except (TypeError, ValueError):
        retry_count = 0
    return retry_count + 1


async def process_payment(event: PaymentEvent) -> None:
    """Process a single payment event.

    The payment row is locked while the gateway is emulated, so duplicate
    deliveries cannot produce conflicting terminal states. A payment that is
    already in a terminal state is not charged again; its webhook is retried.
    """
    async with SessionFactory() as session, session.begin():
        payment = await session.get(Payment, event.payment_id, with_for_update=True)
        if payment is None:
            logger.warning(
                "Payment %s from event %s not found, dropping the message",
                event.payment_id,
                event.event_id,
            )
            return

        if payment.status == PaymentStatus.PENDING.value:
            success = await _gateway.charge(payment.id)
            payment.status = (
                PaymentStatus.SUCCEEDED.value if success else PaymentStatus.FAILED.value
            )
            payment.processed_at = datetime.now(UTC)

        status = PaymentStatus(payment.status)
        processed_at = payment.processed_at or datetime.now(UTC)
        amount = payment.amount
        currency = Currency(payment.currency)
        webhook_url = payment.webhook_url

    logger.info("Payment %s final status: %s", event.payment_id, status.value)

    payload = WebhookPayload(
        event_id=event.event_id,
        event_type=f"payment.{status.value}",
        payment_id=event.payment_id,
        status=status,
        amount=amount,
        currency=currency,
        processed_at=processed_at,
    )

    client = _http_client
    if client is None:
        msg = "HTTP client is not initialized"
        raise RuntimeError(msg)

    await WebhookSender(settings, client=client).send(url=webhook_url, payload=payload)


async def retry_or_dead_letter(
    event: PaymentEvent,
    attempt: int,
    error: Exception,
) -> None:
    error_text = f"{type(error).__name__}: {error}"[:500]
    message_payload = event.model_dump(mode="json")
    retry_queue = retry_queue_for_attempt(attempt)

    if retry_queue is None:
        await broker.publish(
            message_payload,
            exchange=DEAD_LETTER_EXCHANGE,
            routing_key=DEAD_LETTER_ROUTING_KEY,
            persist=True,
            message_id=str(event.event_id),
            headers={"x-attempts": attempt, "x-last-error": error_text},
        )
        logger.error(
            "Event %s for payment %s moved to DLQ after %d attempt(s): %s",
            event.event_id,
            event.payment_id,
            attempt,
            error_text,
        )
        return

    delay_ms = RETRY_DELAYS_MS[attempt - 1]
    await broker.publish(
        message_payload,
        exchange=PAYMENTS_EXCHANGE,
        routing_key=retry_queue.name,
        persist=True,
        message_id=str(event.event_id),
        headers={"x-retry-count": attempt, "x-last-error": error_text},
    )
    logger.warning(
        "Event %s for payment %s scheduled for retry in %.1fs via %s (attempt %d/%d failed): %s",
        event.event_id,
        event.payment_id,
        delay_ms / 1000,
        retry_queue.name,
        attempt,
        MAX_MESSAGE_ATTEMPTS,
        error_text,
    )
