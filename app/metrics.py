from prometheus_client import Counter, Gauge, Histogram

REQUEST_LATENCY = Histogram(
    "ledger_http_request_seconds",
    "HTTP request latency",
    ["method", "route", "status"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
TRANSFERS = Counter("ledger_transfers_total", "Transfer attempts by outcome", ["kind", "outcome"])
IDEMPOTENT_REPLAYS = Counter("ledger_idempotent_replays_total", "Requests answered from cache")
RATE_LIMITED = Counter("ledger_rate_limited_total", "Requests rejected by the rate limiter")
RATE_LIMITER_ERRORS = Counter("ledger_rate_limiter_errors_total", "Redis errors (failed open)")
OUTBOX_PUBLISHED = Counter("ledger_outbox_published_total", "Events relayed", ["partition"])
OUTBOX_FAILURES = Counter("ledger_outbox_publish_failures_total", "Relay failures", ["partition"])
OUTBOX_OWNED_PARTITIONS = Gauge("ledger_outbox_owned_partitions", "Partitions this worker owns")
