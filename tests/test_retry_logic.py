from app.messaging.topology import MAX_MESSAGE_ATTEMPTS, retry_queue_for_attempt


def test_retry_queue_mapping() -> None:
    first = retry_queue_for_attempt(1)
    second = retry_queue_for_attempt(2)

    assert first is not None
    assert second is not None
    assert first.name == "payments.new.retry.1"
    assert second.name == "payments.new.retry.2"


def test_no_retry_queue_after_max_attempts() -> None:
    assert retry_queue_for_attempt(MAX_MESSAGE_ATTEMPTS) is None
    assert retry_queue_for_attempt(MAX_MESSAGE_ATTEMPTS + 1) is None
