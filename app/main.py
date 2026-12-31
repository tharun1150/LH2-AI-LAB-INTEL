from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import text

from app.api.intelligence_routes import router as intelligence_router
from app.core.config import get_settings
from app.core.embedded_worker import embedded_worker_controller
from app.core.logging import configure_logging
from app.core.metrics import metrics
from app.database.session import dispose_engine, get_engine, get_session_factory
from app.modules.ingestion.api.notification_webhook import router as ingestion_router


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    if settings.enable_embedded_workers and settings.database_url:
        await embedded_worker_controller.start(get_session_factory(), settings)
    try:
        yield
    finally:
        await embedded_worker_controller.stop()
        await dispose_engine()


app = FastAPI(title="LH2 AI Lab Intel", lifespan=lifespan)
app.include_router(ingestion_router)
app.include_router(intelligence_router)

FRONTEND_DIST_DIR = Path(__file__).resolve().parent.parent / "frontend" / "dist"
app.mount(
    "/assets",
    StaticFiles(directory=str(FRONTEND_DIST_DIR / "assets"), check_dir=False),
    name="frontend-assets",
)


@app.get("/", response_model=None)
def root(request: Request) -> Any:
    """Serve the built React SPA to browsers or a JSON service index to API clients."""
    accept = request.headers.get("accept", "")
    if "text/html" in accept:
        index_file = FRONTEND_DIST_DIR / "index.html"
        if index_file.is_file():
            return FileResponse(
                index_file,
                headers={"Cache-Control": "no-store, max-age=0"},
            )
        return HTMLResponse(
            content="<h1>LH2 AI Lab Intel</h1><p>Frontend bundle not built. Run: cd frontend && npm install && npm run build</p>",
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        )
    return JSONResponse(
        content={
            "service": "LH2 AI Lab Intel",
            "status": "ok",
            "docs": "/docs",
            "endpoints": {
                "health": "/health",
                "ready": "/health/ready",
                "metrics": "/metrics",
                "dashboard_live": "/api/v1/dashboard/live",
                "sheet_status": "/api/v1/dashboard/sheet-status",
                "companies": "/api/v1/companies",
                "verdicts": "/api/v1/verdicts",
                "run_pipeline": "/api/v1/pipeline/run",
            },
        }
    )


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
