from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

from app.models.enums import Currency, PaymentStatus


class PaymentCreate(BaseModel):
    """Request body for POST /api/v1/payments."""

    model_config = ConfigDict(extra="forbid")

    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=2)
    currency: Currency
    description: str | None = Field(default=None, max_length=1024)
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: HttpUrl


class PaymentCreated(BaseModel):
    """Response for a newly accepted payment."""

    payment_id: UUID
    status: PaymentStatus
    created_at: datetime


class PaymentDetails(BaseModel):
    """Full payment representation."""

    payment_id: UUID
    amount: Decimal
    currency: Currency
    description: str | None
    metadata: dict[str, Any]
    status: PaymentStatus
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None


class PaymentEvent(BaseModel):
    """Event stored in the outbox and published to RabbitMQ."""

    event_id: UUID
    event_type: str
    payment_id: UUID
    occurred_at: datetime


class WebhookPayload(BaseModel):
    """JSON body sent to the payment's webhook URL."""

    event_id: UUID
    event_type: str
    payment_id: UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    processed_at: datetime
