"""Interpret HTTP backoff and classify failures that may be retried."""

from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from random import uniform

import aiohttp

from ._protocol import ApiError


def is_transient(error: Exception) -> bool:
    """Distinguish transport failures and retryable HTTP statuses from rejection."""
    if isinstance(error, ApiError):
        return error.status in {408, 429} or error.status >= 500
    return isinstance(error, (OSError, aiohttp.ClientConnectionError, aiohttp.ClientPayloadError))


def needs_login(error: ApiError) -> bool:
    """Recognize documented session failures without treating every rejection as expiry."""
    if error.action == "login_required":
        return True
    if error.action:
        return False
    codes = {
        401: {"bearer_requerido"},
        403: {"sesion_no_vigente"},
        409: {
            "estado_inconsistente_relogin_requerido",
            "session_id_actual_no_coincide",
            "boot_id_incoherente",
            "refresh_concurrente",
        },
        410: {"RESPUESTA_SESION_NO_RECUPERABLE"},
    }
    return error.code in codes.get(error.status, ())


def authorization_refused(error: ApiError) -> bool:
    """Recognize access or credential refusal that requires application intervention."""
    return error.status in {401, 403} and not needs_login(error) and error.action != "login_again"


def retry_delay(backoff: float, error: Exception) -> float:
    """Use jittered exponential backoff unless the server asks us to wait longer."""
    jittered = min(30.0, backoff * uniform(0.8, 1.2))
    return (
        max(jittered, _retry_after_seconds(error.retry_after))
        if isinstance(error, ApiError)
        else jittered
    )


def _retry_after_seconds(value: str | None) -> float:
    """Read seconds or an HTTP date and cap a server-provided wait at one day."""
    if value is None:
        return 0.0
    value = value.strip()
    if value.isascii() and value.isdigit():
        return float(min(86400, int(value))) if len(value) <= 10 else 86400.0
    try:
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            date = date.replace(tzinfo=UTC)
        return max(0.0, min(86400.0, (date - datetime.now(UTC)).total_seconds()))
    except (TypeError, ValueError, OverflowError):
        return 0.0
