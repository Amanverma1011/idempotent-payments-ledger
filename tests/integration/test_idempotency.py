import asyncio

import httpx
import pytest
from sqlalchemy import text

from tests.conftest import Api

pytestmark = pytest.mark.integration


async def test_retry_with_same_key_replays_response(api: Api) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    first = await api.transfer(a["id"], b["id"], 300, key="retry-key-001")
    again = await api.transfer(a["id"], b["id"], 300, key="retry-key-001")
    assert first.status_code == again.status_code == 201
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json()["id"] == first.json()["id"]
    assert await api.balance(a["id"]) == 700  # debited exactly once


async def test_key_reuse_with_different_body_is_rejected(api: Api) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    assert (await api.transfer(a["id"], b["id"], 300, key="reused-key-01")).status_code == 201
    r = await api.transfer(a["id"], b["id"], 999, key="reused-key-01")
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "idempotency_key_reused"
    assert await api.balance(a["id"]) == 700


async def test_keys_are_scoped_per_client(api: Api) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    r1 = await api.transfer(a["id"], b["id"], 100, key="shared-key-01", client_id="merchant-a")
    r2 = await api.transfer(a["id"], b["id"], 100, key="shared-key-01", client_id="merchant-b")
    assert r1.json()["id"] != r2.json()["id"]
    assert await api.balance(b["id"]) == 200


async def test_business_failure_is_replayed_not_re_executed(api: Api) -> None:
    """A retry must not turn a declined payment into a success after a later top-up."""
    a = await api.funded_account(50)
    b = await api.account()
    declined = await api.transfer(a["id"], b["id"], 100, key="declined-key-1")
    assert declined.status_code == 422

    pool = await api.account("pool", allow_negative=True)
    assert (await api.transfer(pool["id"], a["id"], 500, key="topup-key-01")).status_code == 201

    retry = await api.transfer(a["id"], b["id"], 100, key="declined-key-1")
    assert retry.status_code == 422 and retry.headers["Idempotent-Replayed"] == "true"
    assert await api.balance(b["id"]) == 0


async def test_missing_or_malformed_key(api: Api, client: httpx.AsyncClient) -> None:
    a = await api.funded_account(100)
    b = await api.account()
    body = {"source_account_id": a["id"], "dest_account_id": b["id"], "amount": 1}
    assert (await client.post("/v1/transfers", json=body)).status_code == 400
    r = await client.post("/v1/transfers", json=body, headers={"Idempotency-Key": "short"})
    assert r.status_code == 400


async def test_concurrent_duplicates_execute_once(api: Api, app: object) -> None:
    """20 parallel retries of the same request (e.g. a flaky mobile network) -> one transfer."""
    a = await api.funded_account(10_000)
    b = await api.account()
    results = await asyncio.gather(
        *[api.transfer(a["id"], b["id"], 1_000, key="storm-key-0001") for _ in range(20)]
    )
    assert all(r.status_code == 201 for r in results)
    assert len({r.json()["id"] for r in results}) == 1
    assert sum(r.headers["Idempotent-Replayed"] == "false" for r in results) == 1
    assert await api.balance(a["id"]) == 9_000

    engine = app.state.engine  # type: ignore[attr-defined]
    async with engine.connect() as conn:
        n = (
            await conn.execute(
                text("SELECT COUNT(*) FROM transfers WHERE dest_account_id = :d"), {"d": b["id"]}
            )
        ).scalar_one()
    assert n == 1


async def test_expired_key_can_be_reused(api: Api, app: object) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    first = await api.transfer(a["id"], b["id"], 100, key="expiring-key-1")
    engine = app.state.engine  # type: ignore[attr-defined]
    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE idempotency_keys SET expires_at = now() - interval '1 second'")
        )
    second = await api.transfer(a["id"], b["id"], 100, key="expiring-key-1")
    assert second.status_code == 201 and second.headers["Idempotent-Replayed"] == "false"
    assert second.json()["id"] != first.json()["id"]
