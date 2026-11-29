import hashlib
import json
import zlib
from typing import Any
from uuid import UUID


def request_fingerprint(method: str, path: str, body: dict[str, Any]) -> str:
    """Stable hash of a request. Key order and whitespace must not change the result,
    otherwise a client that re-serialises its payload on retry would be rejected."""
    canonical = json.dumps(
        {"m": method.upper(), "p": path, "b": body},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


def partition_for(key: UUID, partitions: int) -> int:
    """Deterministic partition so all events for one account land on one ordered stream."""
    if partitions < 1:
        raise ValueError("partitions must be >= 1")
    return zlib.crc32(key.bytes) % partitions
