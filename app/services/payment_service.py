import hashlib
import json
import logging
import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Currency, Outbox, Payment, PaymentStatus
from app.schemas import PaymentCreate, PaymentDetails, PaymentEvent
from app.services.errors import IdempotencyConflictError

logger = logging.getLogger(__name__)

PAYMENT_CREATED_EVENT = "payment.created"


def compute_request_hash(payload: PaymentCreate) -> str:
    """Stable hash of the request body used to detect idempotency key reuse."""
    canonical = json.dumps(
        payload.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_payment(
    session: AsyncSession,
    payload: PaymentCreate,
    idempotency_key: str,
) -> tuple[Payment, bool]:
    """Create a payment and its outbox event in a single transaction.

    Returns a tuple of (payment, replayed). ``replayed`` is True when the
    idempotency key was already used with the same request body.
    """
    request_hash = compute_request_hash(payload)

    existing = await _get_by_idempotency_key(session, idempotency_key)
    if existing is not None:
        _ensure_same_request(existing, request_hash)
        return existing, True

    outbox_id = uuid.uuid4()
    payment = Payment(
        id=uuid.uuid4(),
        amount=payload.amount,
        currency=payload.currency.value,
        description=payload.description,
        meta=payload.metadata,
        status=PaymentStatus.PENDING.value,
        idempotency_key=idempotency_key,
        request_hash=request_hash,
        webhook_url=str(payload.webhook_url),
    )
    event = PaymentEvent(
        event_id=outbox_id,
        event_type=PAYMENT_CREATED_EVENT,
        payment_id=payment.id,
        occurred_at=datetime.now(UTC),
    )
    outbox = Outbox(
        id=outbox_id,
        event_type=PAYMENT_CREATED_EVENT,
        payload=event.model_dump(mode="json"),
    )
    session.add_all([payment, outbox])

    try:
        await session.commit()
    except IntegrityError:
        # A concurrent request won the race on the unique idempotency key.
        await session.rollback()
        existing = await _get_by_idempotency_key(session, idempotency_key)
        if existing is None:
            raise
        _ensure_same_request(existing, request_hash)
        logger.info("Idempotent replay after race for key=%s", idempotency_key)
        return existing, True

    await session.refresh(payment)
    logger.info("Payment %s created (amount=%s %s)", payment.id, payment.amount, payment.currency)
    return payment, False


async def _get_by_idempotency_key(session: AsyncSession, key: str) -> Payment | None:
    result = await session.scalars(select(Payment).where(Payment.idempotency_key == key))
    return result.one_or_none()


def _ensure_same_request(payment: Payment, request_hash: str) -> None:
    if payment.request_hash != request_hash:
        msg = "Idempotency-Key was already used with a different request body"
        raise IdempotencyConflictError(msg)


def payment_to_details(payment: Payment) -> PaymentDetails:
    return PaymentDetails(
        payment_id=payment.id,
        amount=payment.amount,
        currency=Currency(payment.currency),
        description=payment.description,
        metadata=payment.meta,
        status=PaymentStatus(payment.status),
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )
