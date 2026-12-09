"""Process identity shared by client instances for the same agent and installation."""

import os
from dataclasses import dataclass, field
from threading import Lock
from time import monotonic
from uuid import UUID, uuid4


@dataclass(slots=True)
class ProcessIdentity:
    """Hold an independent boot ID, uptime origin and sequence for one agent."""

    boot_id: str = field(default_factory=lambda: str(uuid4()))
    started_at: float = field(default_factory=monotonic)
    _sequence: int = field(default=-1, init=False, repr=False)
    _lock: Lock = field(default_factory=Lock, init=False, repr=False)

    def next_sequence(self) -> int:
        """Advance the sequence atomically and refuse to wrap a signed 64-bit count."""
        with self._lock:
            if self._sequence == (1 << 63) - 1:
                raise OverflowError("The heartbeat sequence is exhausted")
            self._sequence += 1
            return self._sequence


_identities: dict[tuple[str, UUID], ProcessIdentity] = {}
_identities_lock = Lock()


def _reset_after_fork() -> None:
    """Create a fresh registry in a child without touching the inherited lock."""
    global _identities, _identities_lock
    _identities = {}
    _identities_lock = Lock()


os.register_at_fork(after_in_child=_reset_after_fork)


def identity_for(base_url: str, guid: UUID) -> ProcessIdentity:
    """Return the identity used by every client for this key in this process."""
    key = (base_url, guid)
    with _identities_lock:
        identity = _identities.get(key)
        if identity is None:
            identity = ProcessIdentity()
            _identities[key] = identity
        return identity
