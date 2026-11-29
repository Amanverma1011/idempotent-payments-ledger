"""Load profile modelled on UPI-style traffic: mostly P2P/P2M transfers, some balance reads,
and a slice of client retries that reuse an Idempotency-Key (flaky mobile networks).

    locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://localhost:8000
"""

import random
import uuid

from locust import HttpUser, between, events, task

ACCOUNTS: list[str] = []
POOL: dict[str, str] = {}


@events.test_start.add_listener
def seed(environment, **_kwargs):  # type: ignore[no-untyped-def]
    import httpx

    host = environment.host
    with httpx.Client(base_url=host, timeout=10) as c:
        pool = c.post("/v1/accounts", json={"owner_ref": "lt-pool", "allow_negative": True}).json()
        POOL["id"] = pool["id"]
        for i in range(200):
            acc = c.post("/v1/accounts", json={"owner_ref": f"lt-user-{i}"}).json()
            c.post(
                "/v1/transfers",
                json={
                    "source_account_id": pool["id"],
                    "dest_account_id": acc["id"],
                    "amount": 10_000_000,
                },
                headers={"Idempotency-Key": f"lt-seed-{acc['id']}"},
            )
            ACCOUNTS.append(acc["id"])


class PaymentsUser(HttpUser):
    wait_time = between(0.01, 0.05)

    def on_start(self) -> None:
        self.client_id = f"lt-client-{uuid.uuid4().hex[:8]}"
        self.recent_keys: list[tuple[str, dict[str, object]]] = []

    def _headers(self, key: str) -> dict[str, str]:
        return {"Idempotency-Key": key, "X-Client-Id": self.client_id}

    @task(10)
    def transfer(self) -> None:
        src, dst = random.sample(ACCOUNTS, 2)
        body = {"source_account_id": src, "dest_account_id": dst, "amount": random.randint(1, 500)}
        key = uuid.uuid4().hex
        self.recent_keys = [*self.recent_keys[-20:], (key, body)]
        self.client.post("/v1/transfers", json=body, headers=self._headers(key), name="transfer")

    @task(2)
    def retry_transfer(self) -> None:
        if not self.recent_keys:
            return
        key, body = random.choice(self.recent_keys)
        with self.client.post(
            "/v1/transfers",
            json=body,
            headers=self._headers(key),
            name="transfer (retry)",
            catch_response=True,
        ) as r:
            if r.headers.get("Idempotent-Replayed") != "true":
                r.failure("retry was not served from the idempotency store")

    @task(4)
    def read_balance(self) -> None:
        self.client.get(f"/v1/accounts/{random.choice(ACCOUNTS)}", name="get account")
