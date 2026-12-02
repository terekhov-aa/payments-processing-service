import asyncio
import logging

from sqlalchemy import func, select

from app.broker import create_broker, declare_topology, payments_exchange
from app.config import get_settings
from app.db import session_factory
from app.models import OutboxEvent

logger = logging.getLogger("outbox_relay")


async def publish_batch(broker, batch_size: int) -> int:
    async with session_factory() as session, session.begin():
        # SKIP LOCKED lets several relay replicas run without publishing the same row twice.
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.id)
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            )
        ).all()
        for event in events:
            # publish() waits for the broker confirm, so a row is marked only after RabbitMQ has it.
            await broker.publish(
                event.payload,
                exchange=payments_exchange,
                routing_key=event.event_type,
                message_id=str(event.id),
                persist=True,
            )
            event.published_at = func.now()
        return len(events)


async def run() -> None:
    settings = get_settings()
    broker = create_broker()
    async with broker:
        await broker.start()
        await declare_topology(broker)
        logger.info("Outbox relay started")
        while True:
            try:
                published = await publish_batch(broker, settings.outbox_batch_size)
            except Exception:
                logger.exception("Outbox publish failed, will retry")
                published = 0
            if published:
                logger.info("Published %d outbox events", published)
            if published < settings.outbox_batch_size:
                await asyncio.sleep(settings.outbox_poll_interval)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(run())
