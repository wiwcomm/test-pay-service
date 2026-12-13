from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import httpx
import pytest

from app.config import Settings
from app.models.enums import Currency, PaymentStatus
from app.schemas import WebhookPayload
from app.services.webhook import WebhookDeliveryError, WebhookSender

EVENT_ID = UUID("11111111-1111-1111-1111-111111111111")
PAYMENT_ID = UUID("22222222-2222-2222-2222-222222222222")


def make_payload() -> WebhookPayload:
    return WebhookPayload(
        event_id=EVENT_ID,
        event_type="payment.succeeded",
        payment_id=PAYMENT_ID,
        status=PaymentStatus.SUCCEEDED,
        amount=Decimal("100.50"),
        currency=Currency.RUB,
        processed_at=datetime.now(UTC),
    )


def make_settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "webhook_max_attempts": 3,
        "webhook_backoff_seconds": 0.0,
        "webhook_timeout_seconds": 1.0,
    }
    values.update(overrides)
    return Settings.model_validate(values)


async def test_webhook_retries_then_succeeds() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if len(calls) < 3:
            return httpx.Response(500)
        return httpx.Response(204)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        sender = WebhookSender(make_settings(), client=client)
        await sender.send(url="https://example.com/webhook", payload=make_payload())

    assert len(calls) == 3
    assert calls[0].headers["X-Webhook-Event-Id"] == str(EVENT_ID)


async def test_webhook_raises_after_all_attempts() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(503)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        sender = WebhookSender(make_settings(webhook_max_attempts=2), client=client)
        with pytest.raises(WebhookDeliveryError):
            await sender.send(url="https://example.com/webhook", payload=make_payload())

    assert len(calls) == 2


async def test_webhook_retries_on_connection_error() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if len(calls) == 1:
            raise httpx.ConnectError("connection refused", request=request)
        return httpx.Response(200)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        sender = WebhookSender(make_settings(), client=client)
        await sender.send(url="https://example.com/webhook", payload=make_payload())

    assert len(calls) == 2


def test_webhook_payload_serializes_amount_as_string() -> None:
    dumped = make_payload().model_dump(mode="json")
    assert dumped["amount"] == "100.50"
    assert dumped["payment_id"] == str(PAYMENT_ID)
