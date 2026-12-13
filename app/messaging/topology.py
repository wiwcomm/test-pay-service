from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

PAYMENTS_EXCHANGE_NAME = "payments"
PAYMENTS_ROUTING_KEY = "payments.new"
PAYMENTS_QUEUE_NAME = "payments.new"

RETRY_DELAYS_MS: tuple[int, ...] = (2_000, 4_000)
MAX_MESSAGE_ATTEMPTS = len(RETRY_DELAYS_MS) + 1
RETRY_QUEUE_NAMES: tuple[str, ...] = tuple(
    f"{PAYMENTS_QUEUE_NAME}.retry.{index}" for index in range(1, len(RETRY_DELAYS_MS) + 1)
)

DEAD_LETTER_EXCHANGE_NAME = "payments.dlx"
DEAD_LETTER_QUEUE_NAME = "payments.dlq"
DEAD_LETTER_ROUTING_KEY = "payments.failed"

PAYMENTS_EXCHANGE = RabbitExchange(
    name=PAYMENTS_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)

PAYMENTS_QUEUE = RabbitQueue(
    name=PAYMENTS_QUEUE_NAME,
    durable=True,
    routing_key=PAYMENTS_ROUTING_KEY,
    arguments={
        "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE_NAME,
        "x-dead-letter-routing-key": DEAD_LETTER_ROUTING_KEY,
    },
)

RETRY_QUEUES: tuple[RabbitQueue, ...] = tuple(
    RabbitQueue(
        name=name,
        durable=True,
        arguments={
            "x-message-ttl": delay_ms,
            "x-dead-letter-exchange": PAYMENTS_EXCHANGE_NAME,
            "x-dead-letter-routing-key": PAYMENTS_ROUTING_KEY,
        },
    )
    for name, delay_ms in zip(RETRY_QUEUE_NAMES, RETRY_DELAYS_MS, strict=True)
)

DEAD_LETTER_EXCHANGE = RabbitExchange(
    name=DEAD_LETTER_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)

DEAD_LETTER_QUEUE = RabbitQueue(name=DEAD_LETTER_QUEUE_NAME, durable=True)


def retry_queue_for_attempt(attempt: int) -> RabbitQueue | None:
    """Return the retry queue for a failed delivery, or None if attempts are exhausted."""
    if attempt >= MAX_MESSAGE_ATTEMPTS:
        return None
    return RETRY_QUEUES[attempt - 1]


async def declare_topology(broker: RabbitBroker) -> None:
    """Declare exchanges, queues and bindings required by the service."""
    exchange = await broker.declare_exchange(PAYMENTS_EXCHANGE)

    queue = await broker.declare_queue(PAYMENTS_QUEUE)
    await queue.bind(exchange, routing_key=PAYMENTS_ROUTING_KEY)

    for retry_queue in RETRY_QUEUES:
        declared = await broker.declare_queue(retry_queue)
        await declared.bind(exchange, routing_key=retry_queue.name)

    dead_letter_exchange = await broker.declare_exchange(DEAD_LETTER_EXCHANGE)
    dead_letter_queue = await broker.declare_queue(DEAD_LETTER_QUEUE)
    await dead_letter_queue.bind(dead_letter_exchange, routing_key=DEAD_LETTER_ROUTING_KEY)
