"""Password-free local observation with no broker, auth or operational API surface."""
from __future__ import annotations

import asyncio
import ipaddress
import logging
import os
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, RedirectResponse, Response
from starlette.middleware.gzip import GZipMiddleware

from apps.api.routes.paper_simulation import router as paper_router
from apps.api.routes.price_research import router as research_router
from apps.dashboard.price_page import router as dashboard_router
from services.research import paper_runtime

logger = logging.getLogger(__name__)


async def refresh_loop(minutes: int) -> None:
    while True:
        try:
            await asyncio.to_thread(paper_runtime.refresh_forward)
        except Exception:
            logger.exception("local virtual account refresh failed")
        await asyncio.sleep(minutes * 60)


@asynccontextmanager
async def lifespan(app: FastAPI):
    minutes = int(os.getenv("QUANT_OBSERVER_REFRESH_MINUTES", "15"))
    task = asyncio.create_task(refresh_loop(minutes)) if 1 <= minutes <= 1440 else None
    app.state.refresh_minutes = minutes if task else None
    try:
        yield
    finally:
        if task:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(title="Quant Local Observer", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1000)


@app.middleware("http")
async def local_observation_only(request: Request, call_next):
    try:
        local = request.client is not None and ipaddress.ip_address(request.client.host).is_loopback
    except ValueError:
        local = False
    if not local or request.url.hostname not in {"127.0.0.1", "localhost", "::1"}:
        return JSONResponse(status_code=403, content={"detail": "local observation only"})
    if request.method not in {"GET", "HEAD"}:
        return JSONResponse(status_code=405, content={"detail": "observer has no write operations"})
    if (request.headers.get("sec-fetch-site") == "cross-site"
            and not (request.headers.get("sec-fetch-mode") == "navigate"
                     and request.url.path in {"/", "/dashboard", "/dashboard/price-research"})):
        return JSONResponse(status_code=403, content={"detail": "cross-site observation is disabled"})
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


@app.get("/")
@app.get("/dashboard")
def home() -> RedirectResponse:
    return RedirectResponse("/dashboard/price-research")


@app.get("/observer/status")
def observer_status() -> dict:
    minutes = getattr(app.state, "refresh_minutes", None)
    refresh = None
    path = paper_runtime.ROOT / "paper/refresh.json"
    if path.is_file():
        refresh = paper_runtime.read_checked(path)
    next_check = None
    if minutes and refresh:
        next_check = (datetime.fromisoformat(refresh["started_at"]) + timedelta(minutes=minutes)).isoformat()
    return {"read_only": True, "password_required": False, "real_trading_available": False,
            "refresh_minutes": minutes, "next_check_at": next_check, "server_time": datetime.now(timezone.utc).isoformat()}


@app.get("/favicon.ico")
def favicon() -> Response:
    return Response(status_code=204)


app.include_router(dashboard_router)
app.include_router(research_router)
app.include_router(paper_router)
