"""Configuration shared by the client, transport and persistent storage."""

import math
import socket
from dataclasses import dataclass, field
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

from ._version import __version__


def normalize_base_url(value: str) -> str:
    """Normalize the installation URL used for both requests and local identity."""
    if not isinstance(value, str) or any(char.isspace() or ord(char) < 32 for char in value):
        raise ValueError("Invalid installation URL")
    url = urlsplit(value)
    if (
        url.scheme not in {"http", "https"}
        or not url.hostname
        or url.username is not None
        or "?" in value
        or "#" in value
        or url.port == 0
    ):
        raise ValueError(
            "Expected an HTTP(S) installation URL without credentials, query or fragment"
        )
    host = (
        f"[{url.hostname}]" if ":" in url.hostname else url.hostname.encode("idna").decode("ascii")
    )
    standard_port = 443 if url.scheme == "https" else 80
    authority = host if url.port in {None, standard_port} else f"{host}:{url.port}"
    return urlunsplit((url.scheme, authority, url.path.rstrip("/") + "/", "", ""))


@dataclass(frozen=True, slots=True)
class AgentOptions:
    """Immutable options for one installation and one provisioned agent."""

    base_url: str
    agent_guid: UUID | str
    agent_secret: str = field(repr=False)
    hostname: str | None = field(default_factory=socket.gethostname)
    agent_version: str | None = f"SDK Python {__version__}"
    request_timeout: float = 30.0
    family_probe_timeout: float = 2.0
    heartbeat_interval: float | None = None

    def __post_init__(self) -> None:
        """Validate options before the client can open a connection."""
        object.__setattr__(self, "base_url", normalize_base_url(self.base_url))
        guid = UUID(self.agent_guid) if isinstance(self.agent_guid, str) else self.agent_guid
        if not isinstance(guid, UUID) or guid.int == 0:
            raise ValueError("The agent GUID must be a nonzero UUID")
        object.__setattr__(self, "agent_guid", guid)
        if not isinstance(self.agent_secret, str) or not 32 <= len(self.agent_secret) <= 256:
            raise ValueError("The agent secret must contain between 32 and 256 characters")
        for name, value, maximum in (
            ("hostname", self.hostname, 255),
            ("agent_version", self.agent_version, 80),
        ):
            if value is not None and (not isinstance(value, str) or len(value) > maximum):
                raise ValueError(f"Invalid {name}")
        _validate_seconds("request_timeout", self.request_timeout, 0.001)
        _validate_seconds("family_probe_timeout", self.family_probe_timeout, 0.001)
        if self.heartbeat_interval is not None:
            _validate_seconds("heartbeat_interval", self.heartbeat_interval, 1.0)


def _validate_seconds(name: str, value: float, minimum: float) -> None:
    """Keep durations in the practical range accepted by the reference SDK."""
    if (
        type(value) not in (int, float)
        or not minimum <= value <= 2_147_483.647
        or not math.isfinite(value)
    ):
        raise ValueError(f"Invalid {name}")
