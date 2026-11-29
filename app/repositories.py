"""SQL access layer. Every function takes an open connection so the caller owns the transaction."""

import json
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncConnection

ACCOUNT_COLS = "id, owner_ref, currency, balance, allow_negative, created_at"
TRANSFER_COLS = (
    "id, source_account_id, dest_account_id, amount, currency, status, reference, "
    "reversal_of, created_at"
)


async def insert_account(
    conn: AsyncConnection, account_id: UUID, owner_ref: str, currency: str, allow_negative: bool
) -> RowMapping:
    res = await conn.execute(
        text(
            f"INSERT INTO accounts (id, owner_ref, currency, allow_negative) "
            f"VALUES (:id, :owner, :cur, :neg) RETURNING {ACCOUNT_COLS}"
        ),
        {"id": account_id, "owner": owner_ref, "cur": currency, "neg": allow_negative},
    )
    return res.mappings().one()


async def get_account(conn: AsyncConnection, account_id: UUID) -> RowMapping | None:
    res = await conn.execute(
        text(f"SELECT {ACCOUNT_COLS} FROM accounts WHERE id = :id"), {"id": account_id}
    )
    return res.mappings().first()


async def lock_accounts(conn: AsyncConnection, ids: list[UUID]) -> dict[UUID, RowMapping]:
    """Row-lock accounts in a global order (by id) so two opposite transfers cannot deadlock."""
    res = await conn.execute(
        text(f"SELECT {ACCOUNT_COLS} FROM accounts WHERE id = ANY(:ids) ORDER BY id FOR UPDATE"),
        {"ids": sorted(ids)},
    )
    return {row["id"]: row for row in res.mappings().all()}


async def apply_delta(conn: AsyncConnection, account_id: UUID, delta: int) -> int:
    res = await conn.execute(
        text(
            "UPDATE accounts SET balance = balance + :d, version = version + 1 "
            "WHERE id = :id RETURNING balance"
        ),
        {"d": delta, "id": account_id},
    )
    return int(res.scalar_one())


async def insert_transfer(conn: AsyncConnection, values: dict[str, Any]) -> RowMapping:
    res = await conn.execute(
        text(
            "INSERT INTO transfers (id, source_account_id, dest_account_id, amount, currency, "
            "status, reference, reversal_of) VALUES (:id, :src, :dst, :amount, :currency, "
            f"'posted', :reference, :reversal_of) RETURNING {TRANSFER_COLS}"
        ),
        values,
    )
    return res.mappings().one()


async def get_transfer(
    conn: AsyncConnection, transfer_id: UUID, *, for_update: bool = False
) -> RowMapping | None:
    lock = " FOR UPDATE" if for_update else ""
    res = await conn.execute(
        text(f"SELECT {TRANSFER_COLS} FROM transfers WHERE id = :id{lock}"), {"id": transfer_id}
    )
    return res.mappings().first()


async def mark_reversed(conn: AsyncConnection, transfer_id: UUID) -> None:
    await conn.execute(
        text("UPDATE transfers SET status = 'reversed' WHERE id = :id"), {"id": transfer_id}
    )


async def insert_entries(conn: AsyncConnection, rows: list[dict[str, Any]]) -> None:
    await conn.execute(
        text(
            "INSERT INTO ledger_entries "
            "(transfer_id, account_id, direction, amount, balance_after) "
            "VALUES (:transfer_id, :account_id, :direction, :amount, :balance_after)"
        ),
        rows,
    )


async def list_entries(
    conn: AsyncConnection, account_id: UUID, limit: int, before_id: int | None
) -> list[RowMapping]:
    res = await conn.execute(
        text(
            "SELECT id, transfer_id, direction, amount, balance_after, created_at "
            "FROM ledger_entries WHERE account_id = :aid "
            "AND (CAST(:before AS BIGINT) IS NULL OR id < :before) "
            "ORDER BY id DESC LIMIT :lim"
        ),
        {"aid": account_id, "before": before_id, "lim": limit},
    )
    return list(res.mappings().all())


async def insert_outbox(
    conn: AsyncConnection,
    event_id: UUID,
    aggregate_id: UUID,
    event_type: str,
    payload: dict[str, Any],
    partition: int,
) -> None:
    await conn.execute(
        text(
            "INSERT INTO outbox_events (event_id, aggregate_id, event_type, payload, partition) "
            "VALUES (:eid, :agg, :type, CAST(:payload AS JSONB), :p)"
        ),
        {
            "eid": event_id,
            "agg": aggregate_id,
            "type": event_type,
            "payload": json.dumps(payload),
            "p": partition,
        },
    )


# ---- idempotency -----------------------------------------------------------


async def try_insert_idempotency_key(
    conn: AsyncConnection,
    client_id: str,
    key: str,
    path: str,
    request_hash: str,
    expires_at: datetime,
) -> bool:
    """INSERT ... ON CONFLICT DO NOTHING. A concurrent duplicate blocks here on the unique index
    until the first transaction commits, then sees the conflict. That gives us exactly-once
    execution without a separate distributed lock."""
    res = await conn.execute(
        text(
            "INSERT INTO idempotency_keys (client_id, idem_key, request_path, request_hash, "
            "response_code, response_body, expires_at) "
            "VALUES (:c, :k, :p, :h, 0, CAST('{}' AS JSONB), :exp) "
            "ON CONFLICT (client_id, idem_key) DO NOTHING RETURNING 1"
        ),
        {"c": client_id, "k": key, "p": path, "h": request_hash, "exp": expires_at},
    )
    return res.first() is not None


async def get_idempotency_key(conn: AsyncConnection, client_id: str, key: str) -> RowMapping | None:
    res = await conn.execute(
        text(
            "SELECT request_path, request_hash, response_code, response_body, expires_at "
            "FROM idempotency_keys WHERE client_id = :c AND idem_key = :k"
        ),
        {"c": client_id, "k": key},
    )
    return res.mappings().first()


async def delete_idempotency_key(conn: AsyncConnection, client_id: str, key: str) -> None:
    await conn.execute(
        text("DELETE FROM idempotency_keys WHERE client_id = :c AND idem_key = :k"),
        {"c": client_id, "k": key},
    )


async def save_idempotent_response(
    conn: AsyncConnection, client_id: str, key: str, code: int, body: dict[str, Any]
) -> None:
    await conn.execute(
        text(
            "UPDATE idempotency_keys SET response_code = :code, "
            "response_body = CAST(:body AS JSONB) WHERE client_id = :c AND idem_key = :k"
        ),
        {"code": code, "body": json.dumps(body), "c": client_id, "k": key},
    )


async def purge_expired_idempotency_keys(conn: AsyncConnection, batch: int = 5000) -> int:
    res = await conn.execute(
        text(
            "DELETE FROM idempotency_keys WHERE ctid IN ("
            "SELECT ctid FROM idempotency_keys WHERE expires_at < now() LIMIT :n)"
        ),
        {"n": batch},
    )
    return int(res.rowcount or 0)


# ---- reconciliation --------------------------------------------------------


_TOTALS_SQL = (
    "SELECT COALESCE(SUM(amount) FILTER (WHERE direction = 'debit'), 0) AS debits, "
    "COALESCE(SUM(amount) FILTER (WHERE direction = 'credit'), 0) AS credits "
    "FROM ledger_entries"
)
_MISMATCHED_SQL = (
    "WITH net AS (SELECT account_id, SUM(CASE WHEN direction = 'credit' "
    "THEN amount ELSE -amount END) AS n FROM ledger_entries GROUP BY account_id) "
    "SELECT a.id FROM accounts a LEFT JOIN net ON net.account_id = a.id "
    "WHERE a.balance <> COALESCE(net.n, 0) ORDER BY a.id"
)
_UNBALANCED_SQL = (
    "SELECT transfer_id FROM ledger_entries GROUP BY transfer_id HAVING COUNT(*) <> 2 "
    "OR SUM(CASE WHEN direction = 'debit' THEN amount ELSE 0 END) <> "
    "SUM(CASE WHEN direction = 'credit' THEN amount ELSE 0 END)"
)


async def reconciliation(conn: AsyncConnection) -> dict[str, Any]:
    """Three invariants: global debits == credits, every account balance equals the net of its
    entries, and every transfer has exactly one balanced debit/credit pair."""
    totals = (await conn.execute(text(_TOTALS_SQL))).mappings().one()
    mismatched: list[UUID] = list((await conn.execute(text(_MISMATCHED_SQL))).scalars().all())
    unbalanced: list[UUID] = list((await conn.execute(text(_UNBALANCED_SQL))).scalars().all())
    count: int = (await conn.execute(text("SELECT COUNT(*) FROM accounts"))).scalar_one()
    return {
        "accounts_checked": int(count),
        "total_debits": int(totals["debits"]),
        "total_credits": int(totals["credits"]),
        "mismatched_accounts": mismatched,
        "unbalanced_transfers": unbalanced,
    }
