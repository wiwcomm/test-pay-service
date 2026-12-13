from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Response, Security, status

from app.api.deps import SessionDep, require_api_key
from app.models import Payment
from app.schemas import PaymentCreate, PaymentCreated, PaymentDetails
from app.services.errors import IdempotencyConflictError
from app.services.payment_service import create_payment, payment_to_details

router = APIRouter(prefix="/payments", tags=["payments"])

IdempotencyKey = Annotated[
    str,
    Header(
        alias="Idempotency-Key",
        description="Unique key that protects against duplicate payment creation.",
        min_length=1,
        max_length=255,
    ),
]


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentCreated,
    summary="Create a payment",
    dependencies=[Security(require_api_key)],
)
async def create_payment_endpoint(
    payload: PaymentCreate,
    idempotency_key: IdempotencyKey,
    session: SessionDep,
    response: Response,
) -> PaymentCreated:
    try:
        payment, replayed = await create_payment(session, payload, idempotency_key)
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    if replayed:
        response.headers["Idempotency-Replayed"] = "true"

    return PaymentCreated(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


@router.get(
    "/{payment_id}",
    response_model=PaymentDetails,
    summary="Get payment details",
    dependencies=[Security(require_api_key)],
)
async def get_payment_endpoint(payment_id: UUID, session: SessionDep) -> PaymentDetails:
    payment = await session.get(Payment, payment_id)
    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Payment not found",
        )
    return payment_to_details(payment)
