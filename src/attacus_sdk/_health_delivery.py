"""Publish fresh statusAgent samples through the live session without using SQLite."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import inf, isfinite

from ._control import Coordination
from ._ids import new_request_id
from ._protocol import ApiError, ProtocolError
from ._retry import authorization_refused, needs_login, retry_delay
from .buffer import TelemetryBatch
from .health import STATUS_AGENT_CATEGORY, STATUS_AGENT_KEY
from .telemetry import (
    IngestionResult,
    SignalDefinition,
    TelemetryObservation,
    TelemetryType,
    decode_telemetry,
    encode_telemetry,
    format_utc,
)

_DEFINITION = SignalDefinition(
    STATUS_AGENT_CATEGORY,
    STATUS_AGENT_KEY,
    TelemetryType.BOOLEAN,
    human_name="Agent service health",
    description="Fresh global health reported by the service and SDK",
)


@dataclass(frozen=True, slots=True)
class _PendingHealth:
    """Hold one immutable health sample until its acknowledgement or expiration."""

    batch: TelemetryBatch
    expires_at: float


class HealthDelivery:
    """Schedule one latest-value health stream alongside durable application telemetry."""

    def __init__(self, interval: float, clock: Callable[[], float]) -> None:
        """Set the publication period and the monotonic clock used for retries."""
        if (
            type(interval) not in (float, int)
            or not 1 <= interval <= 3600
            or not isfinite(interval)
        ):
            raise ValueError("Agent health interval must be between 1 and 3600 seconds")
        self._interval = interval
        self._clock = clock
        self.failure: Exception | None = None
        self._value: bool | None = None
        self._due = -inf
        self._backoff = 1.0
        self._pending: _PendingHealth | None = None
        self._published_window: tuple[float, float] | None = None

    def reset(self) -> None:
        """Discard prior session samples so reconnect starts with a current value."""
        self._value = None
        self._due = -inf
        self._backoff = 1.0
        self._pending = None
        self._published_window = None
        self.failure = None

    def next_due(self, healthy: bool, report_remaining: float) -> float:
        """Schedule changes immediately and periodic refreshes at the normal interval."""
        if self._value is not healthy:
            # A state change supersedes even an unacknowledged sample of the previous state.
            self._value = healthy
            self._due = -inf
            self._backoff = 1.0
            self._pending = None
            self._published_window = None
        if healthy and self._pending is None and self._published_window is not None:
            published_at, valid_until = self._published_window
            if self._clock() + report_remaining > valid_until + 0.001:
                # Renew before the prior wire sample expires when the service extends its report.
                margin = min(1.0, max(0.0, valid_until - published_at) / 4)
                return min(self._due, valid_until - margin)
        return self._due

    async def send_due(
        self,
        healthy: bool,
        report_remaining: float,
        deadline: float,
        send: Callable[[TelemetryBatch, float], Awaitable[IngestionResult]],
    ) -> Coordination | None:
        """Keep bytes stable on retry but replace any old or superseded health sample."""
        now = self._clock()
        if self._pending is None or self._pending.expires_at <= now:
            # A positive sample must expire by the time its supporting service report expires.
            lifetime = min(3 * self._interval, report_remaining) if healthy else 3 * self._interval
            self._pending = self._build_sample(healthy, now, lifetime)
        try:
            result = await send(self._pending.batch, deadline)
            if result.accepted != 1:
                raise ProtocolError("Sentinelia rejected the statusAgent observation")
        except Exception as error:
            if isinstance(error, ApiError) and (needs_login(error) or authorization_refused(error)):
                raise
            self.failure = error
            self._due = self._clock() + retry_delay(self._backoff, error)
            self._backoff = min(30.0, self._backoff * 2)
            return None
        self.failure = None
        published_at = self._clock()
        self._published_window = (published_at, self._pending.expires_at)
        self._pending = None
        self._backoff = 1.0
        self._due = published_at + self._interval
        return result.coordination

    @staticmethod
    def _build_sample(healthy: bool, now: float, lifetime: float) -> _PendingHealth:
        """Create one boolean observation whose published validity matches its freshness."""
        # UTC is sent to the receiver. Retry expiry uses the sender's monotonic clock.
        observed = datetime.now(UTC)
        sample = TelemetryObservation(
            _DEFINITION,
            healthy,
            observed,
            valid_until=observed + timedelta(seconds=lifetime),
            include_definition=True,
        )
        request_id = new_request_id()
        payload = encode_telemetry(
            {
                "telemetriaRequestId": str(request_id),
                "emitidoEnUtc": format_utc(observed),
                "observaciones": [decode_telemetry(sample.payload)],
            }
        )
        return _PendingHealth(TelemetryBatch(request_id, payload, (request_id,)), now + lifetime)
