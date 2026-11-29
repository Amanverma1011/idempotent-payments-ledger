import asyncio
import random

import httpx
import pytest

from tests.conftest import Api

pytestmark = pytest.mark.integration


async def test_parallel_debits_never_overdraw(api: Api) -> None:
    """50 concurrent Rs 1 debits against a Rs 10 balance: exactly 10 may succeed."""
    a = await api.funded_account(1_000)
    b = await api.account()
    results = await asyncio.gather(
        *[api.transfer(a["id"], b["id"], 100, key=f"race-key-{i:04d}") for i in range(50)]
    )
    codes = [r.status_code for r in results]
    assert codes.count(201) == 10
    assert codes.count(422) == 40
    assert await api.balance(a["id"]) == 0
    assert await api.balance(b["id"]) == 1_000


async def test_opposite_transfers_do_not_deadlock(api: Api) -> None:
    """A->B and B->A at the same time is the classic deadlock; ordered locking prevents it."""
    a = await api.funded_account(10_000, "a")
    b = await api.funded_account(10_000, "b")
    calls = []
    for i in range(40):
        src, dst = (a, b) if i % 2 == 0 else (b, a)
        calls.append(api.transfer(src["id"], dst["id"], 50, key=f"swap-key-{i:04d}"))
    results = await asyncio.wait_for(asyncio.gather(*calls), timeout=30)
    assert all(r.status_code == 201 for r in results)
    assert await api.balance(a["id"]) + await api.balance(b["id"]) == 20_000


async def test_reconciliation_after_random_workload(api: Api, client: httpx.AsyncClient) -> None:
    rng = random.Random(7)
    accounts = [await api.funded_account(5_000, f"user-{i}") for i in range(6)]
    calls = []
    for i in range(120):
        src, dst = rng.sample(accounts, 2)
        calls.append(api.transfer(src["id"], dst["id"], rng.randint(1, 900), key=f"wl-key-{i:05d}"))
    results = await asyncio.gather(*calls)
    assert {r.status_code for r in results} <= {201, 422}

    report = (await client.get("/v1/reconciliation")).json()
    assert report["ok"] is True, report
    assert report["total_debits"] == report["total_credits"]
    user_total = sum([await api.balance(acc["id"]) for acc in accounts])
    assert user_total == 6 * 5_000  # money is conserved among users
