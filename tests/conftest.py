import os
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import text

from app.config import Settings
from app.main import create_app

TEST_DB = os.getenv(
    "LEDGER_TEST_DATABASE_URL", "postgresql+asyncpg://ledger:ledger@localhost:5432/ledger_test"
)
TEST_REDIS = os.getenv("LEDGER_TEST_REDIS_URL", "redis://localhost:6379/15")


def make_settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = {
        "database_url": TEST_DB,
        "redis_url": TEST_REDIS,
        "rate_limit_enabled": False,
        "outbox_partitions": 4,
        "log_level": "WARNING",
        "db_pool_size": 30,
        "db_max_overflow": 20,
    }
    base.update(overrides)
    return Settings(**base)


@pytest.fixture(scope="session")
def settings() -> Settings:
    return make_settings()


@pytest.fixture(scope="session")
async def app(settings: Settings) -> AsyncIterator[FastAPI]:
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        yield application


@pytest.fixture(autouse=True)
async def clean_state(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    if "integration" not in request.keywords:
        yield
        return
    application: FastAPI = request.getfixturevalue("app")
    async with application.state.engine.begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE outbox_events, ledger_entries, idempotency_keys, transfers, accounts "
                "RESTART IDENTITY CASCADE"
            )
        )
    await application.state.redis.flushdb()
    yield


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


class Api:
    """Small helper so tests read like a client SDK."""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self.c = client

    async def account(self, owner: str = "user", **kw: Any) -> dict[str, Any]:
        r = await self.c.post("/v1/accounts", json={"owner_ref": owner, **kw})
        assert r.status_code == 201, r.text
        body: dict[str, Any] = r.json()
        return body

    async def funded_account(self, amount: int, owner: str = "user") -> dict[str, Any]:
        pool = await self.account("funding-pool", allow_negative=True)
        acc = await self.account(owner)
        r = await self.transfer(pool["id"], acc["id"], amount, key=f"fund-{acc['id']}")
        assert r.status_code == 201, r.text
        return acc

    async def transfer(
        self,
        src: str,
        dst: str,
        amount: int,
        *,
        key: str,
        client_id: str = "merchant-1",
        **extra: Any,
    ) -> httpx.Response:
        return await self.c.post(
            "/v1/transfers",
            json={"source_account_id": src, "dest_account_id": dst, "amount": amount, **extra},
            headers={"Idempotency-Key": key, "X-Client-Id": client_id},
        )

    async def balance(self, account_id: str) -> int:
        r = await self.c.get(f"/v1/accounts/{account_id}")
        return int(r.json()["balance"])


@pytest.fixture
def api(client: httpx.AsyncClient) -> Api:
    return Api(client)
