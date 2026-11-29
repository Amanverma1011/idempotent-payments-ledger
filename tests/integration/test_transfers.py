import uuid

import httpx
import pytest

from tests.conftest import Api

pytestmark = pytest.mark.integration


async def test_create_and_get_account(api: Api, client: httpx.AsyncClient) -> None:
    acc = await api.account("cust-42", currency="inr")
    assert acc["currency"] == "INR" and acc["balance"] == 0
    r = await client.get(f"/v1/accounts/{acc['id']}")
    assert r.status_code == 200 and r.json()["owner_ref"] == "cust-42"


async def test_unknown_account_404(client: httpx.AsyncClient) -> None:
    r = await client.get(f"/v1/accounts/{uuid.uuid4()}")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "not_found"


async def test_transfer_moves_money_with_double_entry(api: Api, client: httpx.AsyncClient) -> None:
    alice = await api.funded_account(10_000, "alice")
    bob = await api.account("bob")
    r = await api.transfer(alice["id"], bob["id"], 2_500, key="pay-0001-abc", reference="rent")
    assert r.status_code == 201
    assert r.headers["Idempotent-Replayed"] == "false"
    t = r.json()
    assert t["status"] == "posted" and t["reference"] == "rent"
    assert await api.balance(alice["id"]) == 7_500
    assert await api.balance(bob["id"]) == 2_500

    entries = (await client.get(f"/v1/accounts/{bob['id']}/entries")).json()["items"]
    assert len(entries) == 1
    assert entries[0]["direction"] == "credit" and entries[0]["balance_after"] == 2_500

    got = await client.get(f"/v1/transfers/{t['id']}")
    assert got.status_code == 200 and got.json()["amount"] == 2_500


async def test_insufficient_funds(api: Api) -> None:
    a = await api.funded_account(100)
    b = await api.account()
    r = await api.transfer(a["id"], b["id"], 101, key="pay-over-limit")
    assert r.status_code == 422
    body = r.json()["error"]
    assert body["code"] == "insufficient_funds" and body["available"] == 100
    assert await api.balance(a["id"]) == 100


async def test_currency_mismatch(api: Api) -> None:
    a = await api.funded_account(1_000)
    usd = await api.account("usd-wallet", currency="USD")
    r = await api.transfer(a["id"], usd["id"], 10, key="pay-currency-x")
    assert r.status_code == 422 and r.json()["error"]["code"] == "currency_mismatch"


async def test_same_account_rejected(api: Api) -> None:
    a = await api.funded_account(1_000)
    r = await api.transfer(a["id"], a["id"], 10, key="pay-self-loop")
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_transfer"


async def test_unknown_destination(api: Api) -> None:
    a = await api.funded_account(1_000)
    r = await api.transfer(a["id"], str(uuid.uuid4()), 10, key="pay-missing-dst")
    assert r.status_code == 404


async def test_entries_cursor_pagination(api: Api, client: httpx.AsyncClient) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    for i in range(5):
        assert (
            await api.transfer(a["id"], b["id"], 10, key=f"page-key-{i:04d}")
        ).status_code == 201
    first = (await client.get(f"/v1/accounts/{b['id']}/entries?limit=2")).json()
    assert len(first["items"]) == 2 and first["next_cursor"] is not None
    second = (
        await client.get(f"/v1/accounts/{b['id']}/entries?limit=2&cursor={first['next_cursor']}")
    ).json()
    ids = [e["id"] for e in first["items"] + second["items"]]
    assert ids == sorted(ids, reverse=True) and len(set(ids)) == 4


async def test_reversal_restores_balances(api: Api) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    t = (await api.transfer(a["id"], b["id"], 400, key="pay-to-reverse")).json()
    r = await api.c.post(
        f"/v1/transfers/{t['id']}/reversals",
        json={"reason": "UPI debit, credit failed: auto-reversal"},
        headers={"Idempotency-Key": "rev-0001-abc"},
    )
    assert r.status_code == 201
    rev = r.json()
    assert rev["reversal_of"] == t["id"]
    assert rev["source_account_id"] == b["id"] and rev["dest_account_id"] == a["id"]
    assert await api.balance(a["id"]) == 1_000 and await api.balance(b["id"]) == 0
    original = (await api.c.get(f"/v1/transfers/{t['id']}")).json()
    assert original["status"] == "reversed"


async def test_double_reversal_and_reversal_of_reversal_rejected(api: Api) -> None:
    a = await api.funded_account(1_000)
    b = await api.account()
    t = (await api.transfer(a["id"], b["id"], 400, key="pay-rev-twice")).json()
    url = f"/v1/transfers/{t['id']}/reversals"
    first = await api.c.post(url, json={}, headers={"Idempotency-Key": "rev-first-01"})
    assert first.status_code == 201
    second = await api.c.post(url, json={}, headers={"Idempotency-Key": "rev-second-1"})
    assert second.status_code == 409 and second.json()["error"]["code"] == "already_reversed"
    rev_of_rev = await api.c.post(
        f"/v1/transfers/{first.json()['id']}/reversals",
        json={},
        headers={"Idempotency-Key": "rev-of-rev-1"},
    )
    assert rev_of_rev.status_code == 422


async def test_validation_errors(api: Api, client: httpx.AsyncClient) -> None:
    a = await api.account()
    r = await client.post(
        "/v1/transfers",
        json={"source_account_id": a["id"], "dest_account_id": a["id"], "amount": -5},
        headers={"Idempotency-Key": "bad-amount-1"},
    )
    assert r.status_code == 422


async def test_health_and_metrics(client: httpx.AsyncClient) -> None:
    assert (await client.get("/health/live")).json() == {"status": "ok"}
    ready = await client.get("/health/ready")
    assert ready.status_code == 200 and ready.json()["status"]["postgres"] == "ok"
    m = await client.get("/metrics")
    assert "ledger_http_request_seconds" in m.text
