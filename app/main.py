import asyncio
import logging
import os
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from redis.asyncio import Redis

from app import __version__
from app.api import demo, health, routes
from app.config import Settings, get_settings
from app.db import create_engine, run_migrations
from app.errors import LedgerError, RateLimited
from app.logging_setup import configure_logging, request_id_var
from app.metrics import RATE_LIMITED, REQUEST_LATENCY
from app.ratelimit import TokenBucketLimiter
from app.worker.outbox_relay import OutboxRelay, relay_loop

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = settings
        app.state.engine = create_engine(settings)
        app.state.redis = Redis.from_url(
            settings.redis_url, socket_timeout=0.2, socket_connect_timeout=0.2
        )
        app.state.limiter = TokenBucketLimiter(
            app.state.redis, settings.rate_limit_capacity, settings.rate_limit_refill_per_sec
        )
        await run_migrations(app.state.engine)
        relay_stop = asyncio.Event()
        relay_task: asyncio.Task[None] | None = None
        if settings.embedded_relay:
            relay = OutboxRelay(
                app.state.engine, app.state.redis, settings, worker_id=f"api-{os.getpid()}"
            )
            relay_task = asyncio.create_task(relay_loop(relay, settings, relay_stop))
        logger.info(
            "ledger api started",
            extra={"version": __version__, "embedded_relay": settings.embedded_relay},
        )
        yield
        relay_stop.set()
        if relay_task is not None:
            await relay_task
        await app.state.redis.aclose()
        await app.state.engine.dispose()

    app = FastAPI(
        title="Idempotent Payments Ledger",
        version=__version__,
        lifespan=lifespan,
        description="Double-entry ledger with idempotent money movement and an outbox.",
    )
    app.include_router(health.router)
    app.include_router(routes.router)
    app.include_router(demo.router)

    @app.middleware("http")
    async def request_context(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        rid = request.headers.get("x-request-id") or uuid.uuid4().hex
        token = request_id_var.set(rid)
        start = time.perf_counter()
        status_code = 500
        try:
            response: Response
            if settings.rate_limit_enabled and request.url.path.startswith("/v1"):
                client = request.headers.get("x-client-id", "anonymous")
                decision = await request.app.state.limiter.check(client)
                if not decision.allowed:
                    RATE_LIMITED.inc()
                    err = RateLimited("too many requests", client_id=client)
                    response = JSONResponse(
                        status_code=err.status_code,
                        content=err.to_body(),
                        headers={"Retry-After": str(max(1, round(decision.retry_after)))},
                    )
                else:
                    response = await call_next(request)
            else:
                response = await call_next(request)
            response.headers["X-Request-Id"] = rid
            status_code = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            route_path = getattr(route, "path", "unmatched")
            REQUEST_LATENCY.labels(request.method, route_path, str(status_code)).observe(
                time.perf_counter() - start
            )
            request_id_var.reset(token)

    @app.exception_handler(LedgerError)
    async def ledger_error_handler(_: Request, exc: LedgerError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.to_body())

    return app


app = create_app()
