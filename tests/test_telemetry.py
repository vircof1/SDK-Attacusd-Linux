"""Check all telemetry representations and exact numeric and text limits."""

import unittest
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

from attacus_sdk.telemetry import (
    SignalDefinition,
    TelemetryCatalog,
    TelemetryObservation,
    TelemetryType,
    decode_telemetry,
)


class TelemetryModelTests(unittest.TestCase):
    """Compare frozen observation payloads against the OpenAPI wire schema."""

    @classmethod
    def setUpClass(cls):
        """Load the pinned schema and preserve its decimal duration constraints."""
        schema = yaml.safe_load((Path(__file__).parent / "fixtures" / "openapi.yaml").read_bytes())[
            "components"
        ]
        observation = schema["schemas"]["TelemetryObservation"]
        for branch in observation["oneOf"]:
            duration = branch["properties"].get("valorDuracion", {})
            if "multipleOf" in duration:
                duration["multipleOf"] = Decimal(str(duration["multipleOf"]))
        cls.validator = Draft202012Validator(
            {"components": schema, "$ref": "#/components/schemas/TelemetryObservation"},
            format_checker=Draft202012Validator.FORMAT_CHECKER,
        )
        cls.observed_at = datetime(2026, 11, 17, 12, 0, tzinfo=UTC)

    def observation(self, kind, value, **options):
        """Build an observation for one synthetic signal and a known timestamp."""
        return TelemetryObservation(
            SignalDefinition("test", "sample", kind), value, self.observed_at, **options
        )

    def test_all_types_match_contract_and_preserve_exact_values(self):
        """Check all seven discriminators and their independently validated payloads."""
        cases = (
            (TelemetryType.NUMBER, 9_007_199_254_740_993, "valorNumero", 9_007_199_254_740_993),
            (TelemetryType.BOOLEAN, False, "valorBooleano", False),
            (TelemetryType.TEXT, "𐀀" * 2048, "valorTexto", "𐀀" * 2048),
            (TelemetryType.STATE, "ready", "valorEstado", "ready"),
            (
                TelemetryType.JSON,
                {"value": Decimal("0.1234567890123456789")},
                "valorJson",
                {"value": Decimal("0.1234567890123456789")},
            ),
            (TelemetryType.DURATION, Decimal("12.3456"), "valorDuracion", Decimal("12.3456")),
            (TelemetryType.UTC_MOMENT, self.observed_at, "valorMomentoUtc", "2026-11-17T12:00:00Z"),
        )
        for kind, value, key, expected in cases:
            with self.subTest(kind=kind):
                payload = decode_telemetry(self.observation(kind, value).payload)
                self.validator.validate(payload)
                self.assertEqual(payload[key], expected)
                self.assertEqual(payload["observadoEnUtc"], "2026-11-17T12:00:00Z")

    def test_rejects_nonfinite_values_and_invalid_boundaries(self):
        """Reject NaN, boolean coercion, excessive precision and invalid timestamps."""
        for kind, value in (
            (TelemetryType.NUMBER, float("inf")),
            (TelemetryType.NUMBER, True),
            (TelemetryType.JSON, {"nested": [Decimal("NaN")]}),
            (TelemetryType.DURATION, Decimal("0.00001")),
            (TelemetryType.TEXT, "𐀀" * 2049),
            (TelemetryType.UTC_MOMENT, self.observed_at.replace(microsecond=1)),
        ):
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.observation(kind, value)
        with self.assertRaises(ValueError):
            SignalDefinition("test", "duration", TelemetryType.DURATION, unit="ms")

    def test_catalog_and_observation_capture_immutable_metadata(self):
        """Copy metadata once so changes to caller objects never affect delivery."""
        meta = {"number": Decimal("0.1234567890123456789")}
        definition = SignalDefinition("test", "sample", TelemetryType.NUMBER, metadata=meta)
        catalog = TelemetryCatalog((definition,), revision="local-1")
        observation = TelemetryObservation(
            definition, 5, self.observed_at, metadata=meta, include_definition=True
        )
        meta["number"] = Decimal("9")
        self.assertIn(b"0.1234567890123456789", catalog.payload)
        self.assertEqual(observation.payload.count(b"0.1234567890123456789"), 2)
