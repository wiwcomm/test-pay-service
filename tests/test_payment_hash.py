from decimal import Decimal

from app.schemas import PaymentCreate
from app.services.payment_service import compute_request_hash


def make_payload(amount: str = "100.00", url: str = "https://example.com/hook") -> PaymentCreate:
    return PaymentCreate(
        amount=Decimal(amount),
        currency="RUB",
        description="Test payment",
        metadata={"order_id": "42", "customer": "alice"},
        webhook_url=url,
    )


def test_request_hash_is_deterministic_and_order_independent() -> None:
    first = make_payload()
    second = PaymentCreate(
        amount=Decimal("100.00"),
        currency="RUB",
        description="Test payment",
        metadata={"customer": "alice", "order_id": "42"},
        webhook_url="https://example.com/hook",
    )

    assert compute_request_hash(first) == compute_request_hash(second)


def test_request_hash_changes_with_body() -> None:
    base_hash = compute_request_hash(make_payload())

    assert compute_request_hash(make_payload(amount="101.00")) != base_hash
    assert compute_request_hash(make_payload(url="https://example.com/other")) != base_hash
