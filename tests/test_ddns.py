"""Check DDNS request construction against the pinned OpenAPI contract."""

import unittest
from pathlib import Path
from uuid import UUID

import yaml
from jsonschema import Draft202012Validator

from attacus_sdk.ddns import DdnsDesiredState, DdnsIntention


class DdnsRequestTests(unittest.TestCase):
    """Verify that local values map onto the wire contract without lossy conversion."""

    @classmethod
    def setUpClass(cls):
        """Load the independent DDNS request schema with its component references."""
        contract = yaml.safe_load(
            (Path(__file__).parent / "fixtures" / "openapi.yaml").read_bytes()
        )
        cls.validator = Draft202012Validator(
            {
                "components": contract["components"],
                "$ref": "#/components/schemas/DdnsIntentionRequest",
            },
            format_checker=Draft202012Validator.FORMAT_CHECKER,
        )
        cls.concession_id = UUID("01990000-0000-7000-8000-000000000801")

    def test_all_request_modes_validate_with_exact_wire_values(self):
        """Check observed mode, both address types, CNAME, MX and Null MX."""
        cases = (
            (DdnsDesiredState.observed(), {"modo": "observada"}),
            (
                DdnsDesiredState.ipv4("192.0.2.20"),
                {"modo": "declarada", "valor": {"direccionIpv4": "192.0.2.20"}},
            ),
            (
                DdnsDesiredState.ipv6("2001:db8::1"),
                {"modo": "declarada", "valor": {"direccionIpv6": "2001:db8::1"}},
            ),
            (
                DdnsDesiredState.cname("Éxample.NET"),
                {"modo": "declarada", "valor": {"destino": "xn--xample-9ua.net."}},
            ),
            (
                DdnsDesiredState.mx("MAIL.example.net", 10),
                {"modo": "declarada", "valor": {"destino": "mail.example.net.", "prioridad": 10}},
            ),
            (
                DdnsDesiredState.mx(".", 0),
                {"modo": "declarada", "valor": {"destino": ".", "prioridad": 0}},
            ),
        )
        for state, wire in cases:
            with self.subTest(state=state):
                intention = DdnsIntention(self.concession_id, 2**64 - 1, state)
                request = intention._body()
                self.validator.validate(request)
                self.assertEqual(request["estadoDeseado"], wire)
                self.assertEqual(request["versionEsperada"], "18446744073709551615")
                self.assertEqual(request, intention._body())

    def test_rejects_invalid_targets_and_versions_locally(self):
        """Reject malformed addresses, hostnames, Null MX priorities and overflow."""
        for create, args in (
            (DdnsDesiredState.ipv4, ("192.0.02.20",)),
            (DdnsDesiredState.ipv6, ("fe80::1%3",)),
            (DdnsDesiredState.cname, ("invalid-.example",)),
            (DdnsDesiredState.mx, (".", 10)),
        ):
            with self.subTest(args=args), self.assertRaises(ValueError):
                create(*args)
        with self.assertRaises(ValueError):
            DdnsIntention(self.concession_id, 2**64, DdnsDesiredState.observed())
