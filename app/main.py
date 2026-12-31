from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, HTTPException, status
from sqlalchemy import text

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.metrics import metrics
from app.database.session import dispose_engine, get_engine
from app.modules.ingestion.api.notification_webhook import router as ingestion_router


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    try:
        yield
    finally:
        await dispose_engine()


app = FastAPI(title="LH2 AI Lab Intel", lifespan=lifespan)
app.include_router(ingestion_router)


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness check (must stay fast and independent of external services)."""
    return {"status": "ok"}


@app.get("/health/ready")
async def readiness() -> dict[str, str]:
    settings = get_settings()
    if not settings.database_url:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="DATABASE_URL is not configured",
        )
    try:
        engine = get_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Database unavailable: {exc.__class__.__name__}",
        ) from exc
    return {"status": "ready"}


@app.get("/metrics")
def get_metrics() -> dict[str, float | int]:
    return metrics.snapshot()
