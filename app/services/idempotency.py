import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app import repositories as repo
from app.errors import IdempotencyKeyReused, LedgerError
from app.metrics import IDEMPOTENT_REPLAYS

logger = logging.getLogger(__name__)

Handler = Callable[[AsyncConnection], Awaitable[tuple[int, dict[str, Any]]]]


@dataclass(frozen=True)
class IdempotentResult:
    status_code: int
    body: dict[str, Any]
    replayed: bool


async def execute_idempotent(
    engine: AsyncEngine,
    *,
    client_id: str,
    key: str,
    path: str,
    request_hash: str,
    ttl: timedelta,
    handler: Handler,
) -> IdempotentResult:
    """Run `handler` at most once per (client_id, key).

    The key row, the business writes and the outbox row commit in ONE Postgres transaction, so
    there is no window where money moved but the key was not recorded (or the reverse).
    Deterministic business failures (insufficient funds, ...) are stored and replayed too, so a
    retry never flips a 422 into a 201 after the account is topped up. Unexpected errors roll
    everything back, leaving the key free for a safe retry.
    """
    for _ in range(2):
        async with engine.begin() as conn:
            expires_at = datetime.now(UTC) + ttl
            inserted = await repo.try_insert_idempotency_key(
                conn, client_id, key, path, request_hash, expires_at
            )
            if not inserted:
                existing = await repo.get_idempotency_key(conn, client_id, key)
                if existing is None:  # deleted by the purger between our two statements
                    continue
                if existing["expires_at"] < datetime.now(UTC):
                    await repo.delete_idempotency_key(conn, client_id, key)
                    continue
                if existing["request_hash"] != request_hash or existing["request_path"] != path:
                    raise IdempotencyKeyReused(
                        "Idempotency-Key was already used with a different request",
                        idempotency_key=key,
                    )
                IDEMPOTENT_REPLAYS.inc()
                logger.info("idempotent replay", extra={"client_id": client_id, "key": key})
                return IdempotentResult(
                    existing["response_code"], dict(existing["response_body"]), True
                )

            try:
                async with conn.begin_nested():
                    code, body = await handler(conn)
            except LedgerError as exc:
                code, body = exc.status_code, exc.to_body()
            await repo.save_idempotent_response(conn, client_id, key, code, body)
            return IdempotentResult(code, body, False)
    raise RuntimeError("idempotency key kept disappearing; giving up")  # pragma: no cover
