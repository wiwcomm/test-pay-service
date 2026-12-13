class IdempotencyConflictError(Exception):
    """The same idempotency key was reused with a different request body."""
