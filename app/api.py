import hashlib
import json
import secrets
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker import PAYMENT_CREATED
from app.config import get_settings
from app.db import get_session
from app.models import OutboxEvent, Payment, PaymentStatus
from app.schemas import PaymentAccepted, PaymentCreate, PaymentEvent, PaymentRead


async def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> None:
    if x_api_key is None or not secrets.compare_digest(x_api_key, get_settings().api_key):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid or missing X-API-Key")


router = APIRouter(prefix="/api/v1/payments", dependencies=[Depends(require_api_key)])
Session = Annotated[AsyncSession, Depends(get_session)]


def request_hash(body: PaymentCreate) -> str:
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


@router.post("", status_code=status.HTTP_202_ACCEPTED, response_model=PaymentAccepted)
async def create_payment(
    body: PaymentCreate,
    session: Session,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
) -> PaymentAccepted:
    body_hash = request_hash(body)
    payment_id = uuid.uuid4()
    # ON CONFLICT closes the race between two concurrent requests with the same key:
    # exactly one insert wins, the other reads the winner's row.
    inserted = await session.scalar(
        insert(Payment)
        .values(
            id=payment_id,
            amount=body.amount,
            currency=body.currency,
            description=body.description,
            metadata_=body.metadata,
            status=PaymentStatus.PENDING,
            idempotency_key=idempotency_key,
            request_hash=body_hash,
            webhook_url=str(body.webhook_url),
        )
        .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
        .returning(Payment.id)
    )

    if inserted is None:
        await session.rollback()
        existing = await session.scalar(select(Payment).where(Payment.idempotency_key == idempotency_key))
        if existing is None or existing.request_hash != body_hash:
            raise HTTPException(
                status.HTTP_409_CONFLICT, "Idempotency-Key was already used with a different request body"
            )
        payment = existing
    else:
        session.add(
            OutboxEvent(
                event_type=PAYMENT_CREATED,
                payload=PaymentEvent(payment_id=payment_id).model_dump(mode="json"),
            )
        )
        await session.commit()
        payment = await session.get_one(Payment, payment_id)

    return PaymentAccepted(payment_id=payment.id, status=payment.status, created_at=payment.created_at)


@router.get("/{payment_id}", response_model=PaymentRead)
async def get_payment(payment_id: uuid.UUID, session: Session) -> Payment:
    payment = await session.get(Payment, payment_id)
    if payment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Payment not found")
    return payment
