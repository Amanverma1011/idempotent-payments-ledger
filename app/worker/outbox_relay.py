"""Outbox relay: moves committed ledger events from Postgres to Redis Streams.

Partition ownership uses Postgres session-level advisory locks held on a dedicated connection.
Exactly one live relay owns a partition at a time, which preserves per-partition ordering.
If a relay crashes, its connection drops, Postgres releases the locks and another relay picks
the partitions up on its next tick. No ZooKeeper/etcd needed.

Delivery is at-least-once: a crash between XADD and the UPDATE re-sends the batch, so consumers
must dedupe on `event_id` (unique per event).
"""

import asyncio
import contextlib
import json
import logging
import signal
import socket
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app import repositories as repo
from app.config import Settings, get_settings
from app.db import create_engine, run_migrations
from app.logging_setup import configure_logging
from app.metrics import OUTBOX_FAILURES, OUTBOX_OWNED_PARTITIONS, OUTBOX_PUBLISHED

logger = logging.getLogger(__name__)

LOCK_NAMESPACE = 72_300_000
STREAM_MAXLEN = 1_000_000


def stream_name(partition: int) -> str:
    return f"ledger.events.p{partition}"


def backoff_seconds(attempts: int, cap: int) -> float:
    return float(min(cap, 2 ** min(attempts, 16) * 0.5))


class OutboxRelay:
    def __init__(
        self, engine: AsyncEngine, redis: Redis, settings: Settings, worker_id: str
    ) -> None:
        self.engine = engine
        self.redis = redis
        self.settings = settings
        self.worker_id = worker_id
        self.owned: set[int] = set()
        self._lock_conn: AsyncConnection | None = None

    async def _ensure_lock_conn(self) -> AsyncConnection:
        if self._lock_conn is None or self._lock_conn.closed:
            self.owned.clear()
            self._lock_conn = await self.engine.connect()
            # autocommit so the lock connection never sits "idle in transaction"
            await self._lock_conn.execution_options(isolation_level="AUTOCOMMIT")
        return self._lock_conn

    async def acquire_partitions(self) -> set[int]:
        conn = await self._ensure_lock_conn()
        for p in range(self.settings.outbox_partitions):
            if p in self.owned:
                continue
            got: bool = (
                await conn.execute(
                    text("SELECT pg_try_advisory_lock(:k)"), {"k": LOCK_NAMESPACE + p}
                )
            ).scalar_one()
            if got:
                self.owned.add(p)
                logger.info("partition acquired", extra={"partition": p, "worker": self.worker_id})
        OUTBOX_OWNED_PARTITIONS.set(len(self.owned))
        return self.owned

    async def release(self) -> None:
        if self._lock_conn is not None and not self._lock_conn.closed:
            await self._lock_conn.execute(text("SELECT pg_advisory_unlock_all()"))
            await self._lock_conn.close()
        self._lock_conn = None
        self.owned.clear()
        OUTBOX_OWNED_PARTITIONS.set(0)

    async def relay_partition(self, partition: int) -> int:
        async with self.engine.begin() as conn:
            rows = (
                (
                    await conn.execute(
                        text(
                            "SELECT id, event_id, aggregate_id, event_type, payload, attempts, "
                            "next_attempt_at FROM outbox_events "
                            "WHERE partition = :p AND published_at IS NULL "
                            "ORDER BY id LIMIT :n FOR UPDATE SKIP LOCKED"
                        ),
                        {"p": partition, "n": self.settings.outbox_batch_size},
                    )
                )
                .mappings()
                .all()
            )
            if not rows:
                return 0
            # Strict ordering: if the head event is backing off, the whole partition waits.
            if rows[0]["next_attempt_at"] > datetime.now(UTC):
                return 0

            pipe = self.redis.pipeline(transaction=False)
            for row in rows:
                pipe.xadd(
                    stream_name(partition),
                    {
                        "event_id": str(row["event_id"]),
                        "type": row["event_type"],
                        "aggregate_id": str(row["aggregate_id"]),
                        "payload": json.dumps(row["payload"]),
                    },
                    maxlen=STREAM_MAXLEN,
                    approximate=True,
                )
            try:
                await pipe.execute()
            except Exception as exc:
                head = rows[0]
                delay = backoff_seconds(head["attempts"] + 1, self.settings.outbox_max_backoff_sec)
                await conn.execute(
                    text(
                        "UPDATE outbox_events SET attempts = attempts + 1, last_error = :err, "
                        "next_attempt_at = :next WHERE id = :id"
                    ),
                    {
                        "err": repr(exc)[:500],
                        "next": datetime.now(UTC) + timedelta(seconds=delay),
                        "id": head["id"],
                    },
                )
                OUTBOX_FAILURES.labels(str(partition)).inc()
                logger.warning(
                    "publish failed, backing off",
                    extra={"partition": partition, "delay_s": delay, "event_id": head["id"]},
                )
                return 0

            await conn.execute(
                text("UPDATE outbox_events SET published_at = now() WHERE id = ANY(:ids)"),
                {"ids": [r["id"] for r in rows]},
            )
        OUTBOX_PUBLISHED.labels(str(partition)).inc(len(rows))
        return len(rows)

    async def tick(self) -> int:
        await self.acquire_partitions()
        total = 0
        for p in sorted(self.owned):
            total += await self.relay_partition(p)
        return total

    async def purge_expired_keys(self) -> int:
        async with self.engine.begin() as conn:
            return await repo.purge_expired_idempotency_keys(conn)


async def relay_loop(relay: OutboxRelay, settings: Settings, stop: asyncio.Event) -> None:
    ticks = 0
    logger.info("outbox relay started", extra={"partitions": settings.outbox_partitions})
    while not stop.is_set():
        try:
            published = await relay.tick()
            ticks += 1
            if ticks % 300 == 0:
                purged = await relay.purge_expired_keys()
                if purged:
                    logger.info("purged idempotency keys", extra={"count": purged})
        except Exception:
            logger.exception("relay tick failed")
            await relay.release()
            published = 0
        if published == 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), settings.outbox_poll_interval_ms / 1000)
    await relay.release()
    logger.info("outbox relay stopped")


async def run_forever(settings: Settings) -> None:
    configure_logging(settings.log_level)
    engine = create_engine(settings)
    redis = Redis.from_url(settings.redis_url)
    await run_migrations(engine)
    relay = OutboxRelay(engine, redis, settings, worker_id=socket.gethostname())
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await relay_loop(relay, settings, stop)
    await redis.aclose()
    await engine.dispose()


def main() -> None:
    asyncio.run(run_forever(get_settings()))


if __name__ == "__main__":
    main()


__all__ = ["OutboxRelay", "backoff_seconds", "main", "relay_loop", "stream_name"]
