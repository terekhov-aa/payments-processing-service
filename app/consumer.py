import asyncio
import logging
import random

import httpx
from faststream import AckPolicy, FastStream
from faststream.rabbit import RabbitMessage
from sqlalchemy import func, update

from app.broker import create_broker, declare_topology, new_payments_queue, payments_exchange, retry_queue
from app.config import get_settings
from app.db import session_factory
from app.models import Payment, PaymentStatus
from app.schemas import PaymentEvent, WebhookPayload

logger = logging.getLogger("consumer")
settings = get_settings()
broker = create_broker()
app = FastStream(broker)
http_client = httpx.AsyncClient(timeout=settings.webhook_timeout)

ATTEMPT_HEADER = "x-attempt"


class PaymentNotFound(Exception):
    pass


async def emulate_gateway() -> PaymentStatus:
    await asyncio.sleep(random.uniform(settings.gateway_min_delay, settings.gateway_max_delay))
    return PaymentStatus.SUCCEEDED if random.random() < settings.gateway_success_rate else PaymentStatus.FAILED


async def process_payment(event: PaymentEvent) -> None:
    async with session_factory() as session:
        payment = await session.get(Payment, event.payment_id)
        if payment is None:
            raise PaymentNotFound(event.payment_id)

        # A redelivered message must not charge twice: the gateway runs only for pending payments,
        # and the conditional UPDATE keeps the first final status if two deliveries race.
        if payment.status == PaymentStatus.PENDING:
            result = await emulate_gateway()
            await session.execute(
                update(Payment)
                .where(Payment.id == payment.id, Payment.status == PaymentStatus.PENDING)
                .values(status=result, processed_at=func.now())
            )
            await session.commit()
            await session.refresh(payment)
            logger.info("Payment %s processed: %s", payment.id, payment.status)

        if payment.webhook_sent_at is None:
            payload = WebhookPayload(
                payment_id=payment.id,
                status=payment.status,
                amount=payment.amount,
                currency=payment.currency,
                processed_at=payment.processed_at,
            )
            response = await http_client.post(payment.webhook_url, json=payload.model_dump(mode="json"))
            response.raise_for_status()
            payment.webhook_sent_at = func.now()
            await session.commit()
            logger.info("Webhook for payment %s delivered", payment.id)


@broker.subscriber(new_payments_queue, payments_exchange, ack_policy=AckPolicy.MANUAL)
async def handle_payment_created(event: PaymentEvent, message: RabbitMessage) -> None:
    attempt = int(message.headers.get(ATTEMPT_HEADER, 1))
    try:
        await process_payment(event)
    except Exception as exc:
        if attempt >= settings.max_attempts:
            logger.error("Payment %s failed after %d attempts, moving to DLQ: %r", event.payment_id, attempt, exc)
            await message.reject(requeue=False)
            return
        delay = settings.retry_base_delay * 2 ** (attempt - 1)
        logger.warning("Payment %s attempt %d failed (%r), retry in %.1fs", event.payment_id, attempt, exc, delay)
        # Publish the retry before acking, so a crash between the two duplicates the message instead of losing it.
        await broker.publish(
            event,
            queue=retry_queue,
            headers={ATTEMPT_HEADER: attempt + 1},
            expiration=delay,
            message_id=message.message_id,
            persist=True,
        )
        await message.ack()
        return
    await message.ack()


@app.after_startup
async def setup_topology() -> None:
    await declare_topology(broker)


@app.after_shutdown
async def close_http_client() -> None:
    await http_client.aclose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(app.run())
