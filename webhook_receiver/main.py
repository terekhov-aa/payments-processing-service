import logging
import os
import random

from fastapi import FastAPI, HTTPException, Request

logger = logging.getLogger("uvicorn.error")
FAIL_RATE = float(os.getenv("WEBHOOK_FAIL_RATE", "0"))

app = FastAPI(title="Demo webhook receiver")
received: list[dict] = []


@app.post("/webhook")
async def webhook(request: Request) -> dict[str, str]:
    payload = await request.json()
    if random.random() < FAIL_RATE:
        logger.info("Webhook rejected on purpose: %s", payload)
        raise HTTPException(503, "Simulated receiver failure")
    received.append(payload)
    logger.info("Webhook received: %s", payload)
    return {"status": "ok"}


@app.post("/always-fail")
async def always_fail() -> None:
    raise HTTPException(500, "This endpoint always fails, use it to see the DLQ")


@app.get("/received")
async def list_received() -> list[dict]:
    return received
