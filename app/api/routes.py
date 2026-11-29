from datetime import timedelta
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from app import repositories as repo
from app.api.deps import ClientDep, EngineDep, IdemKeyDep, SettingsDep
from app.errors import NotFound
from app.schemas import (
    AccountCreate,
    AccountOut,
    EntryOut,
    EntryPage,
    ReconciliationReport,
    ReversalCreate,
    TransferCreate,
    TransferOut,
)
from app.services import ledger
from app.services.hashing import request_fingerprint
from app.services.idempotency import IdempotentResult, execute_idempotent

router = APIRouter(prefix="/v1")


def _respond(result: IdempotentResult) -> JSONResponse:
    headers = {"Idempotent-Replayed": "true" if result.replayed else "false"}
    return JSONResponse(status_code=result.status_code, content=result.body, headers=headers)


@router.post("/accounts", status_code=201, response_model=AccountOut)
async def create_account(req: AccountCreate, engine: EngineDep) -> AccountOut:
    async with engine.begin() as conn:
        row = await ledger.create_account(conn, req)
    return AccountOut.model_validate(dict(row))


@router.get("/accounts/{account_id}", response_model=AccountOut)
async def get_account(account_id: UUID, engine: EngineDep) -> AccountOut:
    async with engine.connect() as conn:
        row = await repo.get_account(conn, account_id)
    if row is None:
        raise NotFound("account not found", account_id=str(account_id))
    return AccountOut.model_validate(dict(row))


@router.get("/accounts/{account_id}/entries", response_model=EntryPage)
async def list_entries(
    account_id: UUID,
    engine: EngineDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: Annotated[int | None, Query(ge=1)] = None,
) -> EntryPage:
    async with engine.connect() as conn:
        if await repo.get_account(conn, account_id) is None:
            raise NotFound("account not found", account_id=str(account_id))
        rows = await repo.list_entries(conn, account_id, limit, cursor)
    items = [EntryOut.model_validate(dict(r)) for r in rows]
    next_cursor = items[-1].id if len(items) == limit else None
    return EntryPage(items=items, next_cursor=next_cursor)


@router.post(
    "/transfers",
    status_code=201,
    response_model=TransferOut,
    responses={409: {}, 422: {}, 429: {}},
)
async def create_transfer(
    req: TransferCreate,
    request: Request,
    engine: EngineDep,
    settings: SettingsDep,
    client: ClientDep,
    key: IdemKeyDep,
) -> JSONResponse:
    path = request.url.path
    result = await execute_idempotent(
        engine,
        client_id=client,
        key=key,
        path=path,
        request_hash=request_fingerprint("POST", path, req.model_dump(mode="json")),
        ttl=timedelta(hours=settings.idempotency_ttl_hours),
        handler=lambda conn: ledger.post_transfer(conn, req, partitions=settings.outbox_partitions),
    )
    return _respond(result)


@router.get("/transfers/{transfer_id}", response_model=TransferOut)
async def get_transfer(transfer_id: UUID, engine: EngineDep) -> TransferOut:
    async with engine.connect() as conn:
        row = await repo.get_transfer(conn, transfer_id)
    if row is None:
        raise NotFound("transfer not found", transfer_id=str(transfer_id))
    return TransferOut.model_validate(dict(row))


@router.post("/transfers/{transfer_id}/reversals", status_code=201, response_model=TransferOut)
async def reverse_transfer(
    transfer_id: UUID,
    req: ReversalCreate,
    request: Request,
    engine: EngineDep,
    settings: SettingsDep,
    client: ClientDep,
    key: IdemKeyDep,
) -> JSONResponse:
    path = request.url.path
    result = await execute_idempotent(
        engine,
        client_id=client,
        key=key,
        path=path,
        request_hash=request_fingerprint("POST", path, req.model_dump(mode="json")),
        ttl=timedelta(hours=settings.idempotency_ttl_hours),
        handler=lambda conn: ledger.reverse_transfer(
            conn, transfer_id, req.reason, partitions=settings.outbox_partitions
        ),
    )
    return _respond(result)


@router.get("/reconciliation", response_model=ReconciliationReport)
async def reconciliation(engine: EngineDep) -> ReconciliationReport:
    # REPEATABLE READ gives one consistent snapshot across the three aggregate queries.
    async with engine.connect() as conn:
        conn = await conn.execution_options(isolation_level="REPEATABLE READ")
        async with conn.begin():
            data = await repo.reconciliation(conn)
    ok = (
        data["total_debits"] == data["total_credits"]
        and not data["mismatched_accounts"]
        and not data["unbalanced_transfers"]
    )
    return ReconciliationReport(ok=ok, **data)
