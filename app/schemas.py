from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Upper bound per transfer in minor units (Rs 1 crore). Guards against fat-finger and overflow.
MAX_AMOUNT = 1_000_000_000


class AccountCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner_ref: str = Field(min_length=1, max_length=128)
    currency: str = Field(default="INR", min_length=3, max_length=3)
    allow_negative: bool = Field(
        default=False, description="Only for system accounts such as settlement or funding pools"
    )

    @field_validator("currency")
    @classmethod
    def upper_currency(cls, v: str) -> str:
        if not v.isalpha():
            raise ValueError("currency must be a 3-letter ISO 4217 code")
        return v.upper()


class AccountOut(BaseModel):
    id: UUID
    owner_ref: str
    currency: str
    balance: int
    allow_negative: bool
    created_at: datetime


class TransferCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_account_id: UUID
    dest_account_id: UUID
    amount: int = Field(gt=0, le=MAX_AMOUNT, description="Minor units, e.g. paise")
    currency: str = Field(default="INR", min_length=3, max_length=3)
    reference: str | None = Field(default=None, max_length=140)

    @field_validator("currency")
    @classmethod
    def upper_currency(cls, v: str) -> str:
        return v.upper()


class ReversalCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str | None = Field(default=None, max_length=140)


class TransferOut(BaseModel):
    id: UUID
    source_account_id: UUID
    dest_account_id: UUID
    amount: int
    currency: str
    status: Literal["posted", "reversed"]
    reference: str | None
    reversal_of: UUID | None
    created_at: datetime


class EntryOut(BaseModel):
    id: int
    transfer_id: UUID
    direction: Literal["debit", "credit"]
    amount: int
    balance_after: int
    created_at: datetime


class EntryPage(BaseModel):
    items: list[EntryOut]
    next_cursor: int | None


class ReconciliationReport(BaseModel):
    ok: bool
    accounts_checked: int
    total_debits: int
    total_credits: int
    mismatched_accounts: list[UUID]
    unbalanced_transfers: list[UUID]
