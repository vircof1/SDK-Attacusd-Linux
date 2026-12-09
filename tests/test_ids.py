"""Verify the UUIDv7 bit layout and same-millisecond generation."""

import unittest
from unittest.mock import patch
from uuid import RFC_4122

from attacus_sdk._ids import new_request_id


class RequestIdTests(unittest.TestCase):
    """Check operation identifiers independently of HTTP requests."""

    def test_uuidv7_timestamp_and_layout(self):
        """Use a fixed timestamp and entropy to check version and variant bits."""
        timestamp_ms = 0x0123456789AB
        with (
            patch("attacus_sdk._ids.time_ns", return_value=timestamp_ms * 1_000_000 + 999_999),
            patch(
                "attacus_sdk._ids.token_bytes", return_value=bytes.fromhex("f123ff456789abcdef01")
            ),
        ):
            request_id = new_request_id()

        self.assertEqual(request_id.hex, "0123456789ab7123bf456789abcdef01")
        self.assertEqual(request_id.version, 7)
        self.assertEqual(request_id.variant, RFC_4122)

    def test_ids_are_distinct_within_one_millisecond(self):
        """Confirm repeated generation continues to use entropy at a fixed time."""
        with patch("attacus_sdk._ids.time_ns", return_value=1_800_000_000_000_000_000):
            ids = {new_request_id() for _ in range(1_000)}

        self.assertEqual(len(ids), 1_000)
