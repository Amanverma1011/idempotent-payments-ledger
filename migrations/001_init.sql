-- Ledger schema. Amounts are BIGINT minor units (paise for INR): never floats.

CREATE TABLE IF NOT EXISTS accounts (
    id              UUID PRIMARY KEY,
    owner_ref       TEXT        NOT NULL,
    currency        CHAR(3)     NOT NULL,
    balance         BIGINT      NOT NULL DEFAULT 0,
    allow_negative  BOOLEAN     NOT NULL DEFAULT FALSE,
    version         BIGINT      NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT balance_non_negative CHECK (allow_negative OR balance >= 0)
);

CREATE TABLE IF NOT EXISTS transfers (
    id                  UUID PRIMARY KEY,
    source_account_id   UUID        NOT NULL REFERENCES accounts(id),
    dest_account_id     UUID        NOT NULL REFERENCES accounts(id),
    amount              BIGINT      NOT NULL CHECK (amount > 0),
    currency            CHAR(3)     NOT NULL,
    status              TEXT        NOT NULL CHECK (status IN ('posted', 'reversed')),
    reference           TEXT,
    reversal_of         UUID UNIQUE REFERENCES transfers(id),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT distinct_accounts CHECK (source_account_id <> dest_account_id)
);

-- Append-only. Every transfer writes exactly one debit and one credit row.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id              BIGSERIAL PRIMARY KEY,
    transfer_id     UUID        NOT NULL REFERENCES transfers(id),
    account_id      UUID        NOT NULL REFERENCES accounts(id),
    direction       TEXT        NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount          BIGINT      NOT NULL CHECK (amount > 0),
    balance_after   BIGINT      NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ledger_entries_account_idx ON ledger_entries (account_id, id DESC);
CREATE INDEX IF NOT EXISTS ledger_entries_transfer_idx ON ledger_entries (transfer_id);

-- Idempotency keys are scoped per client so two merchants can reuse the same key.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    client_id       TEXT        NOT NULL,
    idem_key        TEXT        NOT NULL,
    request_path    TEXT        NOT NULL,
    request_hash    TEXT        NOT NULL,
    response_code   INT         NOT NULL,
    response_body   JSONB       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (client_id, idem_key)
);
CREATE INDEX IF NOT EXISTS idempotency_keys_expiry_idx ON idempotency_keys (expires_at);

-- Transactional outbox: written in the same DB transaction as the transfer.
CREATE TABLE IF NOT EXISTS outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    event_id        UUID        NOT NULL UNIQUE,
    aggregate_id    UUID        NOT NULL,
    event_type      TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    partition       INT         NOT NULL,
    attempts        INT         NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx
    ON outbox_events (partition, id) WHERE published_at IS NULL;
