"""Reserved service health identity and the host application's reporting handle."""

from collections.abc import Callable
from math import inf, isfinite
from threading import Lock
from time import monotonic

STATUS_AGENT_CATEGORY = "agent"
STATUS_AGENT_KEY = "statusAgent"


def _is_reserved_status_agent(category: object, key: object) -> bool:
    """Recognize the reserved identity and its case and surrounding space aliases."""
    return (
        isinstance(category, str)
        and category.strip().casefold() == STATUS_AGENT_CATEGORY
        and isinstance(key, str)
        and key.strip().casefold() == STATUS_AGENT_KEY.casefold()
    )


def _require_regular_signal(category: object, key: object) -> None:
    """Prevent application telemetry from claiming the service health identity."""
    if _is_reserved_status_agent(category, key):
        raise PermissionError("agent/statusAgent is reserved for service health")


class ServiceHealth:
    """Let the service owner report health from inside its own trust boundary."""

    def __init__(self, *, valid_for: float = 90.0, _clock: Callable[[], float] = monotonic) -> None:
        """Expire an affirmative report if the application stops checking its health."""
        if (
            type(valid_for) not in (float, int)
            or not 1 <= valid_for <= 3600
            or not isfinite(valid_for)
        ):
            raise ValueError("Service health report validity must be between 1 and 3600 seconds")
        self._valid_for = valid_for
        self._clock = _clock
        self._healthy_until = -inf
        self._notify: Callable[[], None] | None = None
        self._lock = Lock()

    def report(self, healthy: bool) -> None:
        """Replace or renew the application's report after running its own health checks."""
        if type(healthy) is not bool:
            raise TypeError("Service health must be a bool")
        with self._lock:
            self._healthy_until = self._clock() + self._valid_for if healthy else -inf
            if self._notify is not None:
                self._notify()

    def _remaining(self) -> float:
        """Return the remaining affirmative report lifetime, or zero for unhealthy."""
        with self._lock:
            return max(0.0, self._healthy_until - self._clock())

    def _bind(self, notify: Callable[[], None]) -> None:
        """Bind a single running client to reports issued by this service owner."""
        with self._lock:
            if self._notify is not None:
                raise RuntimeError(
                    "The service health reporter already belongs to a running client"
                )
            self._notify = notify

    def _unbind(self) -> None:
        """Stop waking the owning client after it releases the reporter."""
        with self._lock:
            self._notify = None
