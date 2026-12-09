"""Parse control messages without retaining raw response bodies in exceptions."""

import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, DecimalException
from uuid import UUID

from ._transport import HttpResponse


class ProtocolError(ValueError):
    """Indicate that a response cannot safely be used to update SDK state."""


@dataclass(frozen=True, slots=True)
class ValidationIssue:
    """Expose a structured server validation detail without making it log output."""

    field: str
    message: str


class ApiError(Exception):
    """Expose an HTTP rejection with optional protocol code and recovery action."""

    def __init__(
        self,
        status: int,
        code: str | None,
        action: str | None,
        retry_after: str | None,
        *,
        current_version: int | None = None,
        request_id: str | None = None,
        server_message: str | None = None,
        quarantine_until: datetime | None = None,
        validation: tuple[ValidationIssue, ...] = (),
        malformed_response: bool = False,
    ) -> None:
        """Keep diagnostic fields separate from the printable exception message."""
        super().__init__(f"Sentinelia rejected the request with HTTP {status}")
        self.status = status
        self.code = code
        self.action = action
        self.retry_after = retry_after
        self.current_version = current_version
        self.request_id = request_id
        self.server_message = server_message
        self.quarantine_until = quarantine_until
        self.validation = validation
        self.malformed_response = malformed_response


def encode_json(value: dict) -> bytes:
    """Serialize a request once so transport retries can use the same bytes."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )


def decode_response(
    response: HttpResponse, *accepted_statuses: int, require_ok: bool = True
) -> dict:
    """Return a JSON response object or a typed error with safe diagnostics."""
    try:
        body = json.loads(
            response.body,
            object_pairs_hook=_unique_object,
            parse_constant=_invalid_constant,
            parse_float=Decimal,
        )
    except (ValueError, DecimalException, RecursionError):
        body = None
    if response.status not in (accepted_statuses or (200,)):
        if 200 <= response.status < 300:
            raise ProtocolError(f"Unexpected HTTP success status {response.status}")
        raise _api_error(response, body)
    if not isinstance(body, dict) or (require_ok and body.get("ok") is not True):
        raise ProtocolError("Expected a successful JSON response object")
    return body


def _api_error(response: HttpResponse, body: object) -> ApiError:
    """Validate error metadata before allowing it to drive session recovery."""
    retry_after = response.headers.get("Retry-After")
    if response.status in {408, 429} or response.status >= 500:
        return ApiError(response.status, None, None, retry_after)
    try:
        fields = require_fields(
            body, "ok requestId code message", "action cuarentenaHastaUtc validation currentVersion"
        )
        if fields["ok"] is not False:
            raise ProtocolError("Expected a failed error envelope")
        action = (
            choice(fields, "action", "continue", "login_required", "login_again")
            if fields.get("action") is not None
            else None
        )
        current_version = None
        if "currentVersion" in fields:
            version = text(fields, "currentVersion", 1, 20)
            if not re.fullmatch(r"0|[1-9][0-9]*", version) or int(version) >= 1 << 64:
                raise ProtocolError("Invalid error currentVersion")
            current_version = int(version)
        validation = fields.get("validation", [])
        if not isinstance(validation, list):
            raise ProtocolError("Invalid error validation")
        issues = []
        for item in validation:
            issue = require_fields(item, "field message")
            issues.append(ValidationIssue(text(issue, "field"), text(issue, "message")))
        return ApiError(
            response.status,
            text(fields, "code"),
            action,
            retry_after,
            current_version=current_version,
            request_id=text(fields, "requestId"),
            server_message=text(fields, "message"),
            quarantine_until=read_time(fields, "cuarentenaHastaUtc")
            if fields.get("cuarentenaHastaUtc") is not None
            else None,
            validation=tuple(issues),
        )
    except ProtocolError:
        return ApiError(response.status, None, None, retry_after, malformed_response=True)


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    """Reject ambiguous JSON objects that repeat a property name."""
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ProtocolError("Duplicate property in response JSON")
    return result


def _invalid_constant(value: str) -> None:
    """Reject nonstandard NaN and Infinity literals in a server response."""
    raise ProtocolError("Invalid numeric constant in response JSON")


def require_fields(value: object, required: str, optional: str = "") -> dict:
    """Check an object has all required keys and no unrecognized keys."""
    keys = set(required.split())
    if (
        not isinstance(value, dict)
        or not keys <= value.keys()
        or not value.keys() <= keys | set(optional.split())
    ):
        raise ProtocolError("Unexpected fields in response object")
    return value


def text(value: dict, key: str, minimum: int = 0, maximum: int | None = None) -> str:
    """Read a string and enforce applicable Unicode code point limits."""
    item = value.get(key)
    if (
        not isinstance(item, str)
        or len(item) < minimum
        or (maximum is not None and len(item) > maximum)
    ):
        raise ProtocolError(f"Invalid response field: {key}")
    return item


def integer(value: dict, key: str, minimum: int = 0, maximum: int = (1 << 63) - 1) -> int:
    """Read an exact integer, rejecting JSON booleans and values outside the range."""
    item = value.get(key)
    if type(item) not in (int, Decimal) or not minimum <= item <= maximum:
        raise ProtocolError(f"Invalid response field: {key}")
    converted = int(item)
    if converted != item:
        raise ProtocolError(f"Invalid response field: {key}")
    return converted


def choice(value: dict, key: str, *choices: str) -> str:
    """Read a string enumeration as defined by the wire contract."""
    item = text(value, key)
    if item not in choices:
        raise ProtocolError(f"Invalid response field: {key}")
    return item


def boolean(value: dict, key: str) -> bool:
    """Read a JSON boolean without coercing integers or strings."""
    item = value.get(key)
    if type(item) is not bool:
        raise ProtocolError(f"Invalid response field: {key}")
    return item


def nullable_text(value: dict, key: str, maximum: int | None = None) -> str | None:
    """Read an optional or explicitly nullable string with a contract limit."""
    return None if value.get(key) is None else text(value, key, maximum=maximum)


def nullable_integer(value: dict, key: str, minimum: int = 0) -> int | None:
    """Read an optional or explicitly nullable exact integer."""
    return None if value.get(key) is None else integer(value, key, minimum)


def read_time(value: dict, key: str) -> datetime:
    """Parse a timestamp with an explicit UTC offset and normalize it to UTC."""
    item = text(value, key)
    if not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?"
        r"([Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
        item,
    ):
        raise ProtocolError(f"Invalid response field: {key}")
    try:
        return datetime.fromisoformat(item.upper()).astimezone(UTC)
    except (ValueError, OverflowError):
        raise ProtocolError(f"Invalid response field: {key}") from None


def read_guid(value: dict, key: str) -> UUID:
    """Read a hyphenated UUID while accepting either hexadecimal letter case."""
    item = text(value, key, 36, 36)
    try:
        guid = UUID(item)
    except ValueError:
        raise ProtocolError(f"Invalid response field: {key}") from None
    if str(guid) != item.lower():
        raise ProtocolError(f"Invalid response field: {key}")
    return guid
