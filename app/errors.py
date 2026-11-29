from typing import Any


class LedgerError(Exception):
    """Base domain error. Carries the HTTP status and a stable machine-readable code."""

    status_code = 400
    code = "ledger_error"

    def __init__(self, message: str, **details: Any) -> None:
        super().__init__(message)
        self.message = message
        self.details = details

    def to_body(self) -> dict[str, Any]:
        return {"error": {"code": self.code, "message": self.message, **self.details}}


class NotFound(LedgerError):
    status_code = 404
    code = "not_found"


class InsufficientFunds(LedgerError):
    status_code = 422
    code = "insufficient_funds"


class CurrencyMismatch(LedgerError):
    status_code = 422
    code = "currency_mismatch"


class InvalidTransfer(LedgerError):
    status_code = 422
    code = "invalid_transfer"


class AlreadyReversed(LedgerError):
    status_code = 409
    code = "already_reversed"


class IdempotencyKeyReused(LedgerError):
    """Same key, different request body: the client has a bug, refuse loudly."""

    status_code = 422
    code = "idempotency_key_reused"


class RateLimited(LedgerError):
    status_code = 429
    code = "rate_limited"
