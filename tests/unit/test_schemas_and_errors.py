from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.errors import InsufficientFunds
from app.schemas import MAX_AMOUNT, AccountCreate, TransferCreate
from app.worker.outbox_relay import backoff_seconds, stream_name


def _transfer(**kw: object) -> TransferCreate:
    data: dict[str, object] = {
        "source_account_id": uuid4(),
        "dest_account_id": uuid4(),
        "amount": 100,
    }
    data.update(kw)
    return TransferCreate.model_validate(data)


@pytest.mark.parametrize("amount", [0, -1, MAX_AMOUNT + 1])
def test_amount_bounds(amount: int) -> None:
    with pytest.raises(ValidationError):
        _transfer(amount=amount)


def test_amount_must_be_integer_minor_units() -> None:
    with pytest.raises(ValidationError):
        _transfer(amount=10.5)


def test_unknown_fields_rejected() -> None:
    with pytest.raises(ValidationError):
        _transfer(fee=5)


def test_currency_normalised() -> None:
    assert _transfer(currency="inr").currency == "INR"
    assert AccountCreate(owner_ref="x", currency="usd").currency == "USD"
    with pytest.raises(ValidationError):
        AccountCreate(owner_ref="x", currency="12$")


def test_error_body_shape() -> None:
    body = InsufficientFunds("too low", available=5).to_body()
    assert body == {"error": {"code": "insufficient_funds", "message": "too low", "available": 5}}


def test_backoff_is_exponential_and_capped() -> None:
    assert backoff_seconds(1, 60) == 1.0
    assert backoff_seconds(2, 60) == 2.0
    assert backoff_seconds(3, 60) == 4.0
    assert backoff_seconds(50, 60) == 60.0


def test_stream_name() -> None:
    assert stream_name(3) == "ledger.events.p3"
