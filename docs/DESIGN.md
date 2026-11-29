# Design: idempotent-payments-ledger

## 1. Requirements

### Functional
1. Create accounts (customer, merchant and system/settlement) in one currency.
2. Move money between two accounts with an `Idempotency-Key`. A retried request returns the
   original response and never moves money twice.
3. Reverse a transfer (refund, or auto-reversal of a failed UPI debit) at most once.
4. Read balances and paginated statements.
5. Publish an event for every committed transfer, for notifications, settlement, fraud and
   analytics.
6. Prove the books balance (reconciliation).

### Non-functional
| Property | Target | How |
|---|---|---|
| Correctness | No double spend, no negative balance, debits = credits | Single ACID txn, row locks, `CHECK` constraint, append-only entries |
| Idempotency window | 24h (configurable) | `idempotency_keys` with `expires_at` plus a purge job |
| Availability | API stays up if Redis is down | Rate limiter fails open; readiness depends on Postgres only |
| Latency | p99 < 500 ms for a transfer at design load | Measured 370 ms p99 at 162 TPS on a shared 2-vCPU box |
| Event delivery | At-least-once, ordered per source account | Outbox, partition ownership, `event_id` for consumer dedupe |
| Auditability | History never mutated | Reversals are new transfers linked by `reversal_of` |

## 2. Capacity estimates

UPI's national volume was 25.47 B transactions in October 2026, about 822 M per day or
~9,500 TPS on average. Assume a peak-to-average ratio of 3x (festive sales, salary days), giving
~28,000 TPS at peak.

One ledger deployment would serve one PSP or bank, not the whole network. Assume **10% share**:

| Metric | Value |
|---|---|
| Average write TPS | ~950 |
| Peak write TPS | ~3,000 |
| Reads (balance + statement), 2:1 to writes | ~6,000 peak RPS |
| Retries arriving at the idempotency store (~15% of writes, as in the load profile) | ~450 TPS peak |

**Storage per transfer** (row plus index overhead, rough):

| Table | Bytes | Retention |
|---|---|---|
| transfers | ~250 | forever |
| ledger_entries (2 rows) | ~2 × 150 | forever |
| outbox_events | ~700 | purge after publish (e.g. 7 days) |
| idempotency_keys | ~800 | 24 h |

- Durable data: ~550 B × 82 M transfers/day ≈ **45 GB/day, ~16 TB/year**. This is why
  `ledger_entries` must be partitioned by time (monthly) and older partitions moved to cheaper
  storage.
- Hot idempotency set: 24 h × 82 M × 800 B ≈ **65 GB**, which fits on a single primary but is the
  first thing to shard.
- Measured single-node throughput: **162 transfers/s** on 2 shared vCPUs. On a dedicated 16-vCPU
  primary this design would be expected to serve low thousands of TPS before needing shards. That
  is an expectation, not a measurement.

## 3. High-level design

```mermaid
flowchart TB
    subgraph Stateless
      API1[API replica]:::svc
      API2[API replica]:::svc
    end
    subgraph Data
      PG[(PostgreSQL primary<br/>+ sync standby)]
      RO[(Read replica)]
      RL[(Redis: rate limits)]
      RS[(Redis Streams / Kafka)]
    end
    subgraph Workers
      R1[Outbox relay]:::svc
      R2[Outbox relay]:::svc
      PURGE[Key purger]:::svc
    end
    API1 & API2 --> PG
    API1 & API2 -. statements .-> RO
    API1 & API2 --> RL
    R1 & R2 --> PG
    R1 & R2 --> RS
    PURGE --> PG
    classDef svc fill:#eef,stroke:#88a
```

- **API replicas** are stateless and scale horizontally behind a load balancer.
- **PostgreSQL** is the single source of truth for balances, entries, idempotency keys and the
  outbox. Keeping them all in one database is the central decision (see section 6).
- **Outbox relays** are N replicas. Each partition is owned by exactly one relay at a time.
- **Redis** handles throttling, which can tolerate loss, and the event stream.

## 4. Low-level design

### 4.1 Transfer transaction

```
BEGIN
  INSERT INTO idempotency_keys(client, key, path, hash, ...) ON CONFLICT DO NOTHING RETURNING 1
  -- no row returned => duplicate: SELECT it, compare hash, replay stored response, COMMIT
  SAVEPOINT
    SELECT ... FROM accounts WHERE id IN (src, dst) ORDER BY id FOR UPDATE
    validate: both exist, same currency, src.balance >= amount (unless allow_negative)
    INSERT transfers
    UPDATE accounts SET balance = balance -/+ amount   -- CHECK(balance >= 0) as a last line
    INSERT ledger_entries (debit, credit) with balance_after
    INSERT outbox_events (partition = crc32(src) % P)
  RELEASE / ROLLBACK TO SAVEPOINT on a business error
  UPDATE idempotency_keys SET response_code, response_body
COMMIT
```

**Why concurrent duplicates execute once:** the second transaction's `INSERT ... ON CONFLICT`
blocks on the unique index entry the first transaction holds. When the first commits, the second
sees the conflict, reads the committed response and replays it. If the first rolls back (crash,
500), the second's insert succeeds and it executes normally. There is no separate lock service and
no "in-progress" state left behind after a crash.

**Why business errors are cached:** if a 422 (insufficient funds) were not stored, a client retry
after a top-up would succeed. The same key would then have two different outcomes, which breaks
the idempotency contract. The savepoint discards the partial business writes while keeping the
key row.

**Deadlock avoidance:** two transfers A→B and B→A both lock `min(A,B)` first, so there is no lock
cycle. This is tested with 40 interleaved opposite transfers.

### 4.2 Outbox relay

- There are `P` partitions (default 8). The partition is chosen by hashing the source account, so
  all events debiting one account are ordered.
- Each relay holds `pg_try_advisory_lock(NS + p)` on a dedicated autocommit connection for every
  partition it owns. If a relay dies, its TCP session ends, Postgres frees the locks, and other
  relays take over on their next tick, typically within one poll interval (200 ms).
- Per tick, per owned partition: `SELECT ... WHERE published_at IS NULL ORDER BY id LIMIT n FOR
  UPDATE SKIP LOCKED`, then one pipelined batch of `XADD` calls, then `UPDATE published_at`.
- On broker failure only the head event gets `attempts+1` and `next_attempt_at = now +
  min(cap, 0.5·2^attempts)`. The partition pauses instead of skipping ahead, which preserves order.
- Delivery is **at-least-once**. A crash between `XADD` and `UPDATE` re-sends the batch, so
  consumers dedupe on `event_id`.

### 4.3 Rate limiter
A token bucket in a Lua script, so read-modify-write is atomic in Redis. It uses `redis.call('TIME')`
so API replicas with clock skew share one consistent bucket. Keys expire once the bucket would be
full again. On any Redis error it **fails open**, because throttling is a protection, not a
correctness mechanism. It applies only to `/v1/*`; health checks are never throttled.

### 4.4 Reconciliation
The checks run in one `REPEATABLE READ` snapshot:
1. `SUM(debits) == SUM(credits)` globally.
2. For each account, `balance == SUM(credits) - SUM(debits)` over its entries.
3. Each transfer has exactly 2 entries of equal amount.

In production this would run on a replica, incrementally (per day partition), and also against
bank/NPCI settlement files.

## 5. Data model

```mermaid
erDiagram
    accounts ||--o{ ledger_entries : has
    transfers ||--|{ ledger_entries : "2 per transfer"
    transfers ||--o| transfers : "reversal_of"
    accounts ||--o{ transfers : "source / dest"
    accounts {
        uuid id PK
        text owner_ref
        char3 currency
        bigint balance "CHECK allow_negative OR balance >= 0"
        bool allow_negative
        bigint version
    }
    transfers {
        uuid id PK
        uuid source_account_id FK
        uuid dest_account_id FK
        bigint amount "CHECK > 0"
        text status "posted | reversed"
        uuid reversal_of "UNIQUE: reverse at most once"
    }
    ledger_entries {
        bigserial id PK
        uuid transfer_id FK
        uuid account_id FK
        text direction "debit | credit"
        bigint amount
        bigint balance_after
    }
    idempotency_keys {
        text client_id PK
        text idem_key PK
        text request_hash "sha256 of canonical JSON"
        int response_code
        jsonb response_body
        timestamptz expires_at
    }
    outbox_events {
        bigserial id PK
        uuid event_id "UNIQUE, consumer dedupe"
        int partition
        jsonb payload
        int attempts
        timestamptz next_attempt_at
        timestamptz published_at "partial index WHERE NULL"
    }
```

Indexes: `ledger_entries(account_id, id DESC)` for statements with keyset pagination;
`outbox_events(partition, id) WHERE published_at IS NULL`, which stays tiny because published rows
drop out of it; `idempotency_keys(expires_at)` for the purger.

Money is stored as `BIGINT` paise. Floats are never used for money.

## 6. Key trade-offs and alternatives considered

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Where idempotency keys live | Same Postgres txn as the transfer | Redis `SETNX` lock + cache | Redis plus a DB is a dual write: a crash between them leaves "key set, money not moved" or the reverse. One ACID transaction removes that window. The cost is extra write load on the primary. |
| Balance storage | Materialised `balance` column + append-only entries | Compute balance from entries on read | O(1) reads and a cheap `CHECK` constraint. Entries remain the audit truth, and reconciliation proves they agree. |
| Concurrency control | Pessimistic `SELECT ... FOR UPDATE` in id order | Optimistic `version` check + retry | Payments contend on popular accounts, and optimistic retries thrash under contention. The `version` column is kept for future CAS-style APIs. |
| Event publishing | Transactional outbox + relay | Publish to the broker inside the request; CDC (Debezium) | In-request publishing is a dual write. CDC is the best option at scale but adds Kafka Connect; the outbox table can later be tailed by Debezium with no app changes. |
| Relay coordination | Postgres advisory locks | ZooKeeper/etcd leases, Kafka consumer groups | Zero extra infrastructure, and lock lifetime is tied to the DB session, so crash = release. The trade-off is greedy assignment with no rebalancing (on the roadmap). |
| Failed-payment handling | Compensating reversal transfer | `UPDATE`/`DELETE` the original | Regulators and auditors need immutable history. A unique `reversal_of` makes double-refund impossible at the DB level. |
| Rate limiter failure | Fail open | Fail closed | A Redis blip must not stop UPI payments. Correctness is still enforced by Postgres. |
| Consistency | Strong (single primary) for writes, replica reads allowed for statements | Eventually consistent multi-leader | Balances must be linearisable per account. Statements can lag a few hundred ms. |

## 7. Failure modes

| Failure | Effect | Handling |
|---|---|---|
| Client times out after commit | Client doesn't know the result | Retries with the same key get the stored response (`Idempotent-Replayed: true`) |
| API crashes mid-transaction | Txn rolled back | Nothing persisted, including the key, so the retry executes cleanly |
| Two identical requests at once | Race | Unique index serialises them; one executes, one replays (tested with 20 in parallel) |
| Overdraft race | Lost update | Row locks plus `CHECK (balance >= 0)` (tested with 50 parallel debits) |
| Deadlock A↔B | Txn aborted | Prevented by global lock order |
| Same key, different payload | Client bug | 422 `idempotency_key_reused` |
| Redis down | No throttling; relay can't publish | Limiter fails open; outbox grows and the relay backs off exponentially, so no events are lost |
| Relay crashes | Its partitions stop | Advisory locks released, peers take over next tick |
| Relay crashes after XADD, before UPDATE | Duplicate events | At-least-once; consumers dedupe on `event_id` |
| Postgres primary down | Writes unavailable | `/health/ready` returns 503 so the LB drains; promote the sync standby (RPO 0). Retries with the same key are safe across failover. |
| Ledger drift (bug, manual SQL) | Books don't balance | `/v1/reconciliation` flags the accounts and transfers |

## 8. Scaling 10x and 100x

**10x (~30k peak TPS for one large PSP):**
- Shard by `hash(account_id)` across e.g. 16 Postgres primaries (Citus or app-level routing). The
  idempotency key goes on the shard of the source account, so the key, the debit and the outbox
  row still commit atomically.
- Same-shard transfers stay single-transaction. Cross-shard transfers become a **saga**: debit
  plus an outbox event "credit pending" on shard A, a credit on shard B consumed idempotently via
  `event_id`, and compensation (auto-reversal) if the credit fails within the TAT.
- **Hot accounts:** split a big merchant's collection account into K sub-accounts (credits go to a
  random sub-account) and roll them up periodically. Or buffer credits and post them in batches,
  since merchants don't need per-transaction real-time balance.
- Move the event bus to Kafka with `partition = account shard`, and consider replacing the relay
  with Debezium CDC.
- Use monthly partitions for `ledger_entries`, and serve statements from read replicas.

**100x (network-switch scale, ~300k TPS):**
- At this scale the problem is regional and multi-tenant: cells per bank or region, each a
  complete copy of this stack, with a global router.
- Consider a purpose-built ledger store (TigerBeetle-style batched double-entry, or
  Spanner/CockroachDB for global strong consistency), keeping this API and the idempotency
  contract unchanged.
- Run streaming reconciliation (Flink) against bank/NPCI settlement files instead of batch SQL.
- Use a hot/cold split for the idempotency store: hot keys in the shard, plus a Bloom filter in
  front to skip the lookup for new keys.

## 9. Observability
- Metrics: `ledger_http_request_seconds{route,status}`, `ledger_transfers_total{kind,outcome}`,
  `ledger_idempotent_replays_total`, `ledger_rate_limited_total`,
  `ledger_outbox_published_total{partition}`, `ledger_outbox_publish_failures_total`,
  `ledger_outbox_owned_partitions`.
- Alerts: outbox pending count or oldest age > 30 s; `reconciliation.ok == false`; replay rate
  spike (a client stuck retrying); 5xx > 0.1%.
- Logs are JSON lines carrying `request_id` (propagated from `X-Request-Id`), `transfer_id` and
  `client_id`.
