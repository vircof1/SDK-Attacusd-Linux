"""Identifiers for idempotent Sentinelia operations."""

from secrets import token_bytes
from time import time_ns
from uuid import UUID


def new_request_id() -> UUID:
    """Generate an RFC 9562 UUIDv7 with a timestamp and 74 random bits."""
    timestamp_ms = time_ns() // 1_000_000
    data = bytearray(timestamp_ms.to_bytes(6, "big") + token_bytes(10))
    data[6] = (data[6] & 0x0F) | 0x70
    data[8] = (data[8] & 0x3F) | 0x80
    return UUID(bytes=bytes(data))
