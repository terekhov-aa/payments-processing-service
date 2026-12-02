from fastapi import FastAPI

from app.api import router

app = FastAPI(title="Payments processing service", version="1.0.0")
app.include_router(router)


@app.get("/health", include_in_schema=False)
async def health() -> dict[str, str]:
    return {"status": "ok"}
