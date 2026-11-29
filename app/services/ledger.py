import logging
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncConnection

from app import repositories as repo
from app.errors import (
    AlreadyReversed,
    CurrencyMismatch,
    InsufficientFunds,
    InvalidTransfer,
    NotFound,
)
from app.metrics import TRANSFERS
from app.schemas import AccountCreate, TransferCreate, TransferOut
from app.services.hashing import partition_for

logger = logging.getLogger(__name__)


def transfer_body(row: RowMapping) -> dict[str, Any]:
    return TransferOut.model_validate(dict(row)).model_dump(mode="json")


async def create_account(conn: AsyncConnection, req: AccountCreate) -> RowMapping:
    return await repo.insert_account(conn, uuid4(), req.owner_ref, req.currency, req.allow_negative)


async def _move_money(
    conn: AsyncConnection,
    *,
    source_id: UUID,
    dest_id: UUID,
    amount: int,
    currency: str,
    reference: str | None,
    reversal_of: UUID | None,
    partitions: int,
    event_type: str,
) -> RowMapping:
    if source_id == dest_id:
        raise InvalidTransfer("source and destination accounts must differ")

    accounts = await repo.lock_accounts(conn, [source_id, dest_id])
    for acc_id in (source_id, dest_id):
        if acc_id not in accounts:
            raise NotFound("account not found", account_id=str(acc_id))
    src, dst = accounts[source_id], accounts[dest_id]

    if src["currency"] != currency or dst["currency"] != currency:
        raise CurrencyMismatch(
            "transfer currency must match both accounts",
            source_currency=src["currency"],
            dest_currency=dst["currency"],
        )
    if not src["allow_negative"] and src["balance"] < amount:
        raise InsufficientFunds(
            "source account balance is too low",
            account_id=str(source_id),
            available=int(src["balance"]),
            requested=amount,
        )

    transfer = await repo.insert_transfer(
        conn,
        {
            "id": uuid4(),
            "src": source_id,
            "dst": dest_id,
            "amount": amount,
            "currency": currency,
            "reference": reference,
            "reversal_of": reversal_of,
        },
    )
    src_after = await repo.apply_delta(conn, source_id, -amount)
    dst_after = await repo.apply_delta(conn, dest_id, amount)
    await repo.insert_entries(
        conn,
        [
            {
                "transfer_id": transfer["id"],
                "account_id": source_id,
                "direction": "debit",
                "amount": amount,
                "balance_after": src_after,
            },
            {
                "transfer_id": transfer["id"],
                "account_id": dest_id,
                "direction": "credit",
                "amount": amount,
                "balance_after": dst_after,
            },
        ],
    )
    body = transfer_body(transfer)
    await repo.insert_outbox(
        conn,
        event_id=uuid4(),
        aggregate_id=source_id,
        event_type=event_type,
        payload=body,
        partition=partition_for(source_id, partitions),
    )
    return transfer


async def post_transfer(
    conn: AsyncConnection, req: TransferCreate, *, partitions: int
) -> tuple[int, dict[str, Any]]:
    try:
        transfer = await _move_money(
            conn,
            source_id=req.source_account_id,
            dest_id=req.dest_account_id,
            amount=req.amount,
            currency=req.currency,
            reference=req.reference,
            reversal_of=None,
            partitions=partitions,
            event_type="transfer.posted",
        )
    except Exception as exc:
        TRANSFERS.labels("transfer", type(exc).__name__).inc()
        raise
    TRANSFERS.labels("transfer", "posted").inc()
    logger.info(
        "transfer posted",
        extra={"transfer_id": str(transfer["id"]), "amount": req.amount},
    )
    return 201, transfer_body(transfer)


async def reverse_transfer(
    conn: AsyncConnection, transfer_id: UUID, reason: str | None, *, partitions: int
) -> tuple[int, dict[str, Any]]:
    """Compensating transfer (refund / failed-UPI auto-reversal). The ledger is append-only, so a
    reversal never edits history: it posts the opposite movement and links it via reversal_of."""
    original = await repo.get_transfer(conn, transfer_id, for_update=True)
    if original is None:
        raise NotFound("transfer not found", transfer_id=str(transfer_id))
    if original["reversal_of"] is not None:
        raise InvalidTransfer("a reversal cannot itself be reversed")
    if original["status"] == "reversed":
        raise AlreadyReversed("transfer is already reversed", transfer_id=str(transfer_id))

    reversal = await _move_money(
        conn,
        source_id=original["dest_account_id"],
        dest_id=original["source_account_id"],
        amount=int(original["amount"]),
        currency=original["currency"],
        reference=reason or f"reversal of {transfer_id}",
        reversal_of=transfer_id,
        partitions=partitions,
        event_type="transfer.reversed",
    )
    await repo.mark_reversed(conn, transfer_id)
    TRANSFERS.labels("reversal", "posted").inc()
    logger.info(
        "transfer reversed",
        extra={"transfer_id": str(transfer_id), "reversal_id": str(reversal["id"])},
    )
    return 201, transfer_body(reversal)
