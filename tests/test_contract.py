"""Verify the pinned contract and its successful and invalid login examples."""

import json
import unittest
from hashlib import sha256
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator, ValidationError

from attacus_sdk._protocol import ApiError, ProtocolError, decode_response, integer
from attacus_sdk._retry import needs_login
from attacus_sdk._transport import HttpResponse

FIXTURE = Path(__file__).parent / "fixtures" / "openapi.yaml"
# Attacus.SDK 1.0.2, commit 8726fbafcaa226db5538ac69de7af7a9d822c82a.
CONTRACT_SHA256 = "29d1bb4c846bce87b57eca5e1618be0efc895f10407d3b2ff91c2b65c4ecd381"


class LoginContractTests(unittest.TestCase):
    """Check the login response with JSON Schema independently of the SDK parser."""

    @classmethod
    def setUpClass(cls):
        """Resolve the login response schema against the local OpenAPI components."""
        contract = yaml.safe_load(FIXTURE.read_bytes())
        login = contract["paths"]["/api/agentes/v1/login"]["post"]
        response = login["responses"]["200"]["content"]["application/json"]
        cls.example = response["examples"]["accepted"]["value"]
        cls.validator = Draft202012Validator(
            {"components": contract["components"], **response["schema"]},
            format_checker=Draft202012Validator.FORMAT_CHECKER,
        )

    def test_contract_file_matches_pinned_source(self):
        """Detect contract drift without requiring a checkout of the reference SDK."""
        self.assertEqual(sha256(FIXTURE.read_bytes()).hexdigest(), CONTRACT_SHA256)

    def test_accepts_login_response(self):
        """Accept the successful response provided in the OpenAPI document."""
        self.validator.validate(self.example)

    def test_rejects_login_response_without_request_id(self):
        """Require the identifier used to correlate an accepted login."""
        invalid = self.example.copy()
        del invalid["requestId"]

        with self.assertRaises(ValidationError) as context:
            self.validator.validate(invalid)

        self.assertEqual(context.exception.validator, "required")


class RouteContractTests(unittest.TestCase):
    """Check every pinned endpoint's success response and rejection boundaries."""

    @classmethod
    def setUpClass(cls):
        """Load the independent OpenAPI schemas for route-level checks."""
        cls.contract = yaml.safe_load(FIXTURE.read_bytes())

    def test_all_eight_routes_validate_and_reject_unexpected_statuses(self):
        """Validate known responses and reject a missing field or unlisted 2xx status."""
        for path, operation in self.contract["paths"].items():
            for method, request in operation.items():
                with self.subTest(method=method, path=path):
                    statuses = tuple(
                        int(status) for status in request["responses"] if status.startswith("2")
                    )
                    self.assertEqual(statuses, (202, 200) if "intenciones" in path else (200,))
                    template_status = 202 if "intenciones" in path else 200
                    template = request["responses"][str(template_status)]["content"][
                        "application/json"
                    ]
                    validator = Draft202012Validator(
                        {"components": self.contract["components"], **template["schema"]},
                        format_checker=Draft202012Validator.FORMAT_CHECKER,
                    )
                    sample = next(iter(template["examples"].values()))["value"]
                    validator.validate(sample)
                    corrupt = dict(sample)
                    del corrupt["requestId"]
                    with self.assertRaises(ValidationError):
                        validator.validate(corrupt)
                    body = json.dumps(sample).encode()
                    self.assertEqual(
                        decode_response(HttpResponse(template_status, {}, body), *statuses), sample
                    )
                    with self.assertRaises(ProtocolError):
                        decode_response(HttpResponse(201, {}, body), *statuses)

    def test_malformed_errors_preserve_status_but_cannot_direct_relogin(self):
        """Ignore recovery instructions from an invalid error envelope."""
        body = b'{"ok":true,"action":"login_required","code":"sesion_no_vigente"}'
        with self.assertRaises(ApiError) as caught:
            decode_response(HttpResponse(403, {}, body))
        self.assertEqual(caught.exception.status, 403)
        self.assertTrue(caught.exception.malformed_response)
        self.assertFalse(needs_login(caught.exception))

    def test_exposes_validation_and_correlation_without_printing_server_content(self):
        """Retain actionable fields while keeping exception text suitable for logs."""
        body = b'{"ok":false,"requestId":"r","code":"invalid","message":"private","validation":[{"field":"x","message":"bad"}]}'
        with self.assertRaises(ApiError) as caught:
            decode_response(HttpResponse(422, {}, body))
        self.assertEqual(caught.exception.request_id, "r")
        self.assertEqual(caught.exception.validation[0].field, "x")
        self.assertNotIn("private", str(caught.exception))

    def test_control_integer_parsing_is_exact_and_rejects_boolean_or_fraction(self):
        """Preserve large integers even when a JSON sender uses decimal notation."""
        reply = HttpResponse(
            200, {}, b'{"ok":true,"exact":9007199254740993.0,"boolean":true,"fraction":1.25}'
        )
        values = decode_response(reply)
        self.assertEqual(integer(values, "exact"), 9_007_199_254_740_993)
        for invalid in ("boolean", "fraction"):
            with self.subTest(key=invalid), self.assertRaises(ProtocolError):
                integer(values, invalid)
