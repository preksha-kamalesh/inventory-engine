import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
import sys
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.api.checkout import router as checkout_router, validate_test_fault_point
from app.api.reservations import router as reservation_router
from app.config import Settings, load_settings
from app.db.pool import create_health_pool, create_request_pool
from app.workers.reconciler import run_reconciler
from app.workers.sweeper import run_sweeper


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line JSON carrying replica_id."""

    def __init__(self, replica_id: str) -> None:
        super().__init__()
        self.replica_id = replica_id

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "replica_id": getattr(record, "replica_id", self.replica_id),
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, separators=(",", ":"))


def configure_logging(replica_id: str, level: str) -> None:
    """Install JSON logging across app and uvicorn loggers."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter(replica_id))

    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)

    for logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uv_logger = logging.getLogger(logger_name)
        uv_logger.handlers = [handler]
        uv_logger.setLevel(level)
        uv_logger.propagate = False


logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    validate_test_fault_point()
    cfg = settings or load_settings()

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI):
        configure_logging(cfg.replica_id, cfg.log_level)
        request_pool = create_request_pool(cfg)
        health_pool = create_health_pool(cfg)
        await request_pool.open(wait=True, timeout=cfg.db_pool_timeout_s)
        try:
            await health_pool.open(wait=True, timeout=cfg.db_pool_timeout_s)
        except Exception:
            await request_pool.close()
            raise
        fastapi_app.state.settings = cfg
        fastapi_app.state.request_pool = request_pool
        fastapi_app.state.health_pool = health_pool
        payment_client = httpx.AsyncClient(
            base_url=cfg.payment_url,
            timeout=3.0,
            limits=httpx.Limits(max_connections=1000),
        )
        fastapi_app.state.payment_client = payment_client
        sweeper_stop = asyncio.Event()
        reconciler_stop = asyncio.Event()
        sweeper_task = asyncio.create_task(
            run_sweeper(cfg, sweeper_stop),
            name="reservation-sweeper",
        )
        reconciler_task = asyncio.create_task(
            run_reconciler(cfg, reconciler_stop),
            name="saga-reconciler",
        )
        logger.info("replica pools opened")
        try:
            yield
        finally:
            sweeper_stop.set()
            reconciler_stop.set()
            await sweeper_task
            await reconciler_task
            await payment_client.aclose()
            await health_pool.close()
            await request_pool.close()
            logger.info("replica pools closed")

    fastapi_app = FastAPI(title="Inventory Engine", lifespan=lifespan)
    fastapi_app.include_router(reservation_router)
    fastapi_app.include_router(checkout_router)

    @fastapi_app.get("/healthz")
    async def healthz(request: Request) -> JSONResponse:
        app_cfg: Settings = request.app.state.settings
        health_pool = request.app.state.health_pool
        try:
            async with health_pool.connection(timeout=app_cfg.db_health_pool_timeout_s) as conn:
                await conn.execute("SELECT 1")
            return JSONResponse(
                status_code=200,
                content={"status": "ok", "replica_id": app_cfg.replica_id},
            )
        except Exception as exc:
            logger.warning("healthz check failed: %s", exc)
            return JSONResponse(
                status_code=503,
                content={"status": "unhealthy", "replica_id": app_cfg.replica_id},
            )

    return fastapi_app


app = create_app()
