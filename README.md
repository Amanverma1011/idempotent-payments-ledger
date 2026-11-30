# idempotent-payments-ledger

A double-entry payments ledger that a client can retry safely. Duplicate requests, network
timeouts and concurrent retries never move money twice, every rupee is accounted for, and every
committed transfer is published as an event without dual-write bugs.

Built with FastAPI, PostgreSQL 16 and Redis 7. It is designed as a small distributed system:
stateless API replicas, a horizontally scalable outbox relay with partition ownership, and a
shared rate limiter.

## The problem

UPI processed a record **25.47 billion transactions in October 2026**
([Entrepreneur India](https://india.entrepreneur.com/?p=101219)), which is more than 800 million a
day. At that volume the rare cases happen all the time: the customer's account is debited but the
beneficiary is never credited, a mobile client times out and taps "Pay" again, or a PSP retries a
request whose first attempt actually succeeded.

The RBI's circular on harmonising turnaround time (TAT) for failed transactions makes this a
compliance issue, not just a UX one. Failed UPI debits must be auto-reversed within a fixed TAT
(T+1 for most P2P failures), and the bank pays the customer compensation for every day it is late
([RBI notification](https://rbi.org.in/commonperson/English/Scripts/Notification.aspx?Id=3074),
[NPCI circular](https://www.npci.org.in/PDF/npci/imps/circular/2019/IMPS-UPI-I-OC-93-I-FY-19-20-I-Harmonisation-of-Turn-Around-Time(TAT)-and-customer-compensation-for-failed-transaction.pdf)).
A ledger that double-debits on retry, or cannot prove where money went, costs real money.

This project implements the core that sits under a wallet, PSP or bank's money movement:

- **Idempotent writes.** This follows the pattern described by
  [Stripe](https://stripe.com/blog/idempotency) and
  [Brandur Leach](https://brandur.org/idempotency-keys): the idempotency key is stored in the same
  database transaction as the money movement.
- **Double-entry bookkeeping.** Every transfer writes exactly one debit and one credit, and a
  reconciliation endpoint proves the books balance
  ([ByteByteGo on reconciliation](https://blog.bytebytego.com/p/payment-reconciliation)).
- **Transactional outbox.** Events are committed together with the transfer and relayed to Redis
  Streams, so there is never "money moved but no event" or the reverse
  ([microservices.io](https://microservices.io/patterns/data/transactional-outbox.html)).
- **Compensating reversals** for refunds and failed-transaction auto-reversals. History is
  append-only and never edited.

## Features

- `POST /v1/transfers` with a required `Idempotency-Key`. Keys are scoped per client and kept for
  24h. The same key with a different body is rejected with 422.
- Deterministic failures (insufficient funds, currency mismatch) are stored and replayed. A retry
  can never flip a declined payment into a success after a later top-up.
- Concurrency safety: account rows are locked in a global order, so there are no deadlocks; a DB
  `CHECK` constraint means a balance can never go negative.
- Reversals via `POST /v1/transfers/{id}/reversals`. A transfer can be reversed only once, and a
  reversal cannot itself be reversed.
- Cursor-paginated account statements.
- Outbox relay workers share partitions through Postgres advisory locks, with automatic failover
  and exponential backoff when the broker is down.
- A Redis token-bucket rate limiter per client: an atomic Lua script that uses the Redis server
  clock and fails open.
- JSON structured logs with request IDs, Prometheus `/metrics`, and `/health/live` plus
  `/health/ready`.
- A reconciliation report checking three invariants over a consistent snapshot.

## Architecture

```mermaid
flowchart LR
    C[Clients / PSP apps] -->|HTTPS + Idempotency-Key| LB[Load balancer]
    LB --> A1[API replica 1]
    LB --> A2[API replica N]
    A1 & A2 -->|token bucket, Lua| R[(Redis)]
    A1 & A2 -->|single ACID txn:<br/>idempotency key + transfer +<br/>entries + outbox row| PG[(PostgreSQL)]
    subgraph Relay pool
      W1[Relay 1<br/>owns partitions 0-3]
      W2[Relay 2<br/>owns partitions 4-7]
    end
    PG -->|poll pending events<br/>per owned partition| W1 & W2
    W1 & W2 -->|XADD ledger.events.pN| RS[(Redis Streams)]
    RS --> D[Downstream consumers:<br/>notifications, settlement,<br/>fraud, analytics]
```

Transfer request path:

```mermaid
sequenceDiagram
    participant C as Client
    participant API
    participant PG as PostgreSQL
    C->>API: POST /v1/transfers (Idempotency-Key: k1)
    API->>PG: BEGIN
    API->>PG: INSERT idempotency_keys ... ON CONFLICT DO NOTHING
    alt key already exists
        PG-->>API: existing row (after first txn commits)
        API-->>C: stored response, Idempotent-Replayed: true
    else new key
        API->>PG: SAVEPOINT
        API->>PG: SELECT accounts ... ORDER BY id FOR UPDATE
        API->>PG: INSERT transfer, UPDATE balances, INSERT 2 entries, INSERT outbox
        API->>PG: UPDATE idempotency_keys SET response
        API->>PG: COMMIT
        API-->>C: 201 Created, Idempotent-Replayed: false
    end
```

## Tech stack

| Layer | Choice | Why |
|---|---|---|
| API | FastAPI, Pydantic v2 | Typed validation, async I/O, OpenAPI for free |
| Store of record | PostgreSQL 16 (asyncpg, SQLAlchemy Core) | ACID, row locks, `CHECK` constraints, advisory locks |
| Rate limit and event bus | Redis 7 (Lua, Streams) | Atomic token bucket; ordered, replayable streams |
| Observability | JSON logs, Prometheus client | Shippable to Loki/ELK, Grafana dashboards |
| Quality | pytest, ruff, mypy `--strict`, Locust | Unit plus real-database integration tests |
| Delivery | Docker (multi-stage, non-root), Compose, GitHub Actions | |

## Quick start

```bash
docker compose up -d --build        # postgres, redis, api, 2 relay replicas
curl localhost:8000/health/ready
```

Local development without Docker for the app:

```bash
cp .env.example .env
pip install -e ".[dev]"
make run            # API on :8000 (applies migrations on start)
make relay          # outbox relay in another terminal
make test           # needs Postgres + Redis (see LEDGER_TEST_* env vars in tests/conftest.py)
make lint
```

## Deploy (Render, free tier)

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/Amanverma1011/idempotent-payments-ledger)

[`render.yaml`](render.yaml) is a Render Blueprint. It provisions the Docker web service, a
managed PostgreSQL and a Redis-compatible Key Value store in Singapore, and wires the connection
strings together. Click the button (or **New → Blueprint** and pick this repo), then **Apply**.

- Migrations run on startup, and the health check is `/health/ready`.
- The free tier has no background workers, so `LEDGER_EMBEDDED_RELAY=true` runs the outbox relay
  inside the API process. On a paid plan, add a worker with
  `python -m app.worker.outbox_relay` and turn the embedded relay off.
- `postgres://` URLs from managed providers are converted to the asyncpg driver automatically.
- Free web services sleep when idle, so the first request after a while takes ~30-60 s.

## API

All amounts are integers in minor units (paise). Errors have the shape
`{"error": {"code": "...", "message": "...", ...details}}`.

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/accounts` | `{owner_ref, currency="INR", allow_negative=false}`. `allow_negative` is for system and settlement accounts only |
| GET | `/v1/accounts/{id}` | Current balance |
| GET | `/v1/accounts/{id}/entries?limit=50&cursor=` | Statement, newest first, keyset pagination |
| POST | `/v1/transfers` | **Requires `Idempotency-Key`**, optional `X-Client-Id`. 201 / 404 / 422 / 429 |
| GET | `/v1/transfers/{id}` | |
| POST | `/v1/transfers/{id}/reversals` | **Requires `Idempotency-Key`**. 409 if already reversed |
| GET | `/v1/reconciliation` | `ok`, total debits/credits, mismatched accounts, unbalanced transfers |
| GET | `/health/live`, `/health/ready`, `/metrics` | Readiness fails only when Postgres is down |

```bash
POOL=$(curl -s -XPOST localhost:8000/v1/accounts -H 'content-type: application/json' \
  -d '{"owner_ref":"bank-settlement","allow_negative":true}' | jq -r .id)
ALICE=$(curl -s -XPOST localhost:8000/v1/accounts -H 'content-type: application/json' \
  -d '{"owner_ref":"alice"}' | jq -r .id)

# Send the same request twice: money moves once and the second response is a replay
for i in 1 2; do
  curl -si -XPOST localhost:8000/v1/transfers -H 'content-type: application/json' \
    -H 'Idempotency-Key: upi-7f3a9c21' -H 'X-Client-Id: psp-1' \
    -d "{\"source_account_id\":\"$POOL\",\"dest_account_id\":\"$ALICE\",\"amount\":50000}" \
    | grep -i idempotent-replayed
done
```

Interactive docs are served at `http://localhost:8000/docs`.

## Measured results

**Tests:** 47 tests (17 unit, 30 integration against real PostgreSQL and Redis) pass in about 6 s.
They include a concurrency test where 20 parallel duplicates produce exactly 1 transfer, a race
where 50 parallel debits against a balance that covers 10 give exactly 10 successes, and 40
interleaved A→B / B→A transfers that complete with no deadlock.

**Load test (Locust, 60 s, 50 users)** on one 2-vCPU VM that also ran Postgres, Redis, the relay
and Locust itself. Full details are in [`loadtest/results/summary.md`](loadtest/results/summary.md).

| | req/s | p50 | p95 | p99 | failures |
|---|---|---|---|---|---|
| Transfers | 161.6 | 160 ms | 280 ms | 370 ms | 0 |
| Retries (same key) | 31.9 | 130 ms | 230 ms | 290 ms | 0 |
| Balance reads | 66.0 | 81 ms | 150 ms | 190 ms | 0 |
| Aggregate | 259.6 | 130 ms | 270 ms | 340 ms | 0 / 15,597 |

After the run, reconciliation returned `ok: true` and all 1,919 retries were replays. All 9,924
outbox events were relayed, with commit-to-publish lag of p50 82 ms and p99 308 ms.

## Limitations

- There is a single PostgreSQL primary. Sharding by account is designed in
  [docs/DESIGN.md](docs/DESIGN.md) but not implemented.
- A hot account (a large merchant's collection account) serialises on its row lock. Sub-accounts
  or batched settlement would fix this (see the design doc).
- Authentication is out of scope. `X-Client-Id` stands in for an authenticated API-key or mTLS
  identity.
- Single currency per transfer, with no FX.
- Redis Streams is the event bus in this MVP. Kafka would be the production choice for
  multi-day retention and consumer groups at scale.
- Migrations are plain idempotent SQL files, not Alembic.

## Roadmap

- [ ] Account-hash sharding with a router service, plus cross-shard transfers via a saga
- [ ] Sub-ledger splitting for hot merchant accounts
- [ ] Kafka sink for the outbox relay, and a consumer library that dedupes on `event_id`
- [ ] Time-based partitioning of `ledger_entries` (`pg_partman`) and an archival job
- [ ] A scheduled job that auto-reverses transfers stuck in pending past the RBI TAT
- [ ] OpenTelemetry tracing, and Grafana dashboards for outbox lag and replay rate

## Design

Requirements, capacity estimates, data model, trade-offs, failure modes and the 10x/100x scaling
plan are in [docs/DESIGN.md](docs/DESIGN.md).

## License

MIT © Aman Verma
