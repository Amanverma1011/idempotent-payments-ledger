# Load test run: 2026-11-29

**Environment:** one 2-vCPU Linux VM. Locust, PostgreSQL 16, Redis 7, the API (uvicorn, 4 workers)
and one outbox relay all ran on the same machine, so these numbers are a floor, not a ceiling.

**Command:** `locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s`
(50 users, 200 seeded accounts, rate limiter on, 8 outbox partitions).

| Endpoint | Requests | Failures | req/s | p50 | p95 | p99 |
|---|---|---|---|---|---|---|
| POST /v1/transfers | 9,710 | 0 | 161.6 | 160 ms | 280 ms | 370 ms |
| POST /v1/transfers (retry, same key) | 1,919 | 0 | 31.9 | 130 ms | 230 ms | 290 ms |
| GET /v1/accounts/{id} | 3,968 | 0 | 66.0 | 81 ms | 150 ms | 190 ms |
| **Aggregate** | **15,597** | **0** | **259.6** | 130 ms | 270 ms | 340 ms |

**After the run:**
- All 1,919 retries came back with `Idempotent-Replayed: true`. None moved money twice.
- `GET /v1/reconciliation` returned `ok: true`. Debits = credits = 2,002,455,942 paise across 201
  accounts, with no mismatched accounts and no unbalanced transfers.
- Outbox: 9,924 events written and 9,924 relayed to Redis Streams, with 0 still pending.
  Commit-to-publish lag was p50 82 ms and p99 308 ms.
- 0 ERROR log lines from the API or the relay.
