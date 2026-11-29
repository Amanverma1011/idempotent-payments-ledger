from uuid import UUID, uuid4

import pytest

from app.services.hashing import partition_for, request_fingerprint


def test_fingerprint_ignores_key_order() -> None:
    a = request_fingerprint("POST", "/v1/transfers", {"amount": 10, "currency": "INR"})
    b = request_fingerprint("post", "/v1/transfers", {"currency": "INR", "amount": 10})
    assert a == b


def test_fingerprint_changes_with_body_path_and_method() -> None:
    base = request_fingerprint("POST", "/v1/transfers", {"amount": 10})
    assert base != request_fingerprint("POST", "/v1/transfers", {"amount": 11})
    assert base != request_fingerprint("POST", "/v1/other", {"amount": 10})
    assert base != request_fingerprint("PUT", "/v1/transfers", {"amount": 10})


def test_partition_is_deterministic_and_in_range() -> None:
    key = UUID("6f1c0b9e-3c1f-4d5c-9b7a-0e2f3a4b5c6d")
    assert partition_for(key, 8) == partition_for(key, 8)
    for _ in range(500):
        assert 0 <= partition_for(uuid4(), 8) < 8


def test_partition_spreads_load() -> None:
    counts = [0] * 8
    for _ in range(8000):
        counts[partition_for(uuid4(), 8)] += 1
    # each bucket should be within +-20% of the mean (1000)
    assert min(counts) > 800 and max(counts) < 1200


def test_partition_rejects_zero() -> None:
    with pytest.raises(ValueError):
        partition_for(uuid4(), 0)
