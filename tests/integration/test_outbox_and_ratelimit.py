import json
import uuid

import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy import text

from app.ratelimit import TokenBucketLimiter
from app.services.hashing import partition_for
from app.worker.outbox_relay import OutboxRelay, stream_name
from tests.conftest import TEST_REDIS, Api, make_settings

pytestmark = pytest.mark.integration


async def _pending(app: FastAPI) -> int:
    async with app.state.engine.connect() as conn:
        n: int = (
            await conn.execute(
                text("SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL")
            )
        ).scalar_one()
    return n


async def test_transfer_writes_outbox_event_atomically(api: Api, app: FastAPI) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    await api.transfer(a["id"], b["id"], 10, key="outbox-key-01")
    await api.transfer(a["id"], b["id"], 10_000, key="outbox-key-02")  # declined: no event
    async with app.state.engine.connect() as conn:
        types = (
            (await conn.execute(text("SELECT event_type FROM outbox_events ORDER BY id")))
            .scalars()
            .all()
        )
    assert types == ["transfer.posted", "transfer.posted"]  # funding + one successful transfer


async def test_relay_publishes_in_order_and_marks_done(api: Api, app: FastAPI) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    for i in range(5):
        await api.transfer(a["id"], b["id"], 1 + i, key=f"relay-key-{i:03d}")

    relay = OutboxRelay(app.state.engine, app.state.redis, app.state.settings, "w1")
    try:
        assert await relay.tick() == 6
        assert await _pending(app) == 0
        assert await relay.tick() == 0  # nothing left, nothing re-sent
    finally:
        await relay.release()

    part = partition_for(uuid.UUID(a["id"]), app.state.settings.outbox_partitions)
    msgs = await app.state.redis.xrange(stream_name(part))
    amounts = [
        json.loads(m[1][b"payload"])["amount"]
        for m in msgs
        if json.loads(m[1][b"payload"])["source_account_id"] == a["id"]
    ]
    assert amounts == [1, 2, 3, 4, 5]


async def test_relay_backs_off_when_broker_is_down(api: Api, app: FastAPI) -> None:
    a = await api.funded_account(1_000)
    dead = Redis.from_url("redis://localhost:1/0", socket_connect_timeout=0.1)
    relay = OutboxRelay(app.state.engine, dead, app.state.settings, "w-dead")
    try:
        assert await relay.tick() == 0
    finally:
        await relay.release()
        await dead.aclose()
    async with app.state.engine.connect() as conn:
        row = (
            (
                await conn.execute(
                    text(
                        "SELECT attempts, last_error, next_attempt_at > now() AS waiting "
                        "FROM outbox_events WHERE aggregate_id <> :a"
                    ),
                    {"a": a["id"]},
                )
            )
            .mappings()
            .one()
        )
    assert row["attempts"] == 1 and row["last_error"] and row["waiting"]
    assert await _pending(app) == 1


async def test_partition_failover_between_relays(app: FastAPI) -> None:
    settings = app.state.settings
    r1 = OutboxRelay(app.state.engine, app.state.redis, settings, "w1")
    r2 = OutboxRelay(app.state.engine, app.state.redis, settings, "w2")
    try:
        assert await r1.acquire_partitions() == set(range(settings.outbox_partitions))
        assert await r2.acquire_partitions() == set()  # all owned by w1
        await r1.release()  # simulate w1 crash / shutdown
        assert await r2.acquire_partitions() == set(range(settings.outbox_partitions))
    finally:
        await r1.release()
        await r2.release()


async def test_token_bucket_limits_and_reports_retry_after() -> None:
    redis = Redis.from_url(TEST_REDIS)
    limiter = TokenBucketLimiter(redis, capacity=3, refill_per_sec=1)
    await redis.delete("rl:burst-client", "rl:other-client")
    try:
        decisions = [await limiter.check("burst-client") for _ in range(4)]
        assert [d.allowed for d in decisions] == [True, True, True, False]
        assert decisions[-1].retry_after > 0
        assert (await limiter.check("other-client")).allowed  # buckets are per client
    finally:
        await redis.aclose()


async def test_limiter_fails_open_when_redis_down() -> None:
    dead = Redis.from_url("redis://localhost:1/0", socket_connect_timeout=0.1)
    limiter = TokenBucketLimiter(dead, capacity=1, refill_per_sec=1)
    try:
        assert all([(await limiter.check("c")).allowed for _ in range(3)])
    finally:
        await dead.aclose()


async def test_rate_limit_middleware_returns_429() -> None:
    from app.main import create_app

    limited = create_app(
        make_settings(
            rate_limit_enabled=True, rate_limit_capacity=2, rate_limit_refill_per_sec=0.01
        )
    )
    async with limited.router.lifespan_context(limited):
        await limited.state.redis.delete("rl:tight-client")
        transport = httpx.ASGITransport(app=limited)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            h = {"X-Client-Id": "tight-client"}
            codes = [(await c.get("/v1/reconciliation", headers=h)).status_code for _ in range(3)]
            assert codes == [200, 200, 429]
            r = await c.get("/v1/reconciliation", headers=h)
            assert (
                r.json()["error"]["code"] == "rate_limited" and int(r.headers["Retry-After"]) >= 1
            )
            assert (await c.get("/health/live", headers=h)).status_code == 200  # not limited


async def test_embedded_relay_publishes_from_api_process() -> None:
    import asyncio

    from app.main import create_app

    embedded = create_app(make_settings(embedded_relay=True, outbox_poll_interval_ms=20))
    async with embedded.router.lifespan_context(embedded):
        transport = httpx.ASGITransport(app=embedded)
        async with httpx.AsyncClient(transport=transport, base_url="http://e") as c:
            api = Api(c)
            a = await api.funded_account(500)
            b = await api.account()
            assert (await api.transfer(a["id"], b["id"], 5, key="embedded-01")).status_code == 201
        for _ in range(100):
            if await _pending(embedded) == 0:
                break
            await asyncio.sleep(0.05)
        assert await _pending(embedded) == 0
