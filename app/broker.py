from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.config import get_settings

PAYMENT_CREATED = "payments.new"

payments_exchange = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
dead_letter_exchange = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)

new_payments_queue = RabbitQueue(
    PAYMENT_CREATED,
    durable=True,
    routing_key=PAYMENT_CREATED,
    arguments={
        "x-dead-letter-exchange": dead_letter_exchange.name,
        "x-dead-letter-routing-key": "payments.dlq",
    },
)

# No consumer reads this queue: a message waits here for its per-message TTL,
# then RabbitMQ dead-letters it back to payments.new. This is the retry delay.
retry_queue = RabbitQueue(
    "payments.retry",
    durable=True,
    arguments={
        "x-dead-letter-exchange": payments_exchange.name,
        "x-dead-letter-routing-key": PAYMENT_CREATED,
    },
)

dead_letter_queue = RabbitQueue("payments.dlq", durable=True, routing_key="payments.dlq")


def create_broker() -> RabbitBroker:
    return RabbitBroker(get_settings().rabbit_url)


async def declare_topology(broker: RabbitBroker) -> None:
    payments = await broker.declare_exchange(payments_exchange)
    dlx = await broker.declare_exchange(dead_letter_exchange)
    new_payments = await broker.declare_queue(new_payments_queue)
    await new_payments.bind(payments, routing_key=PAYMENT_CREATED)
    await broker.declare_queue(retry_queue)
    dlq = await broker.declare_queue(dead_letter_queue)
    await dlq.bind(dlx, routing_key=dead_letter_queue.routing_key)
