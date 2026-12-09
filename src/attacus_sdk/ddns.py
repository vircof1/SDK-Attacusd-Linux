"""Public DDNS values and validation for the Sentinelia wire contract."""

import re
from dataclasses import dataclass, field
from datetime import datetime
from ipaddress import ip_address
from uuid import RFC_4122, UUID

from ._ids import new_request_id
from ._protocol import (
    ProtocolError,
    choice,
    integer,
    nullable_text,
    read_guid,
    read_time,
    require_fields,
    text,
)

_RECORD_TYPES = ("A", "AAAA", "CNAME", "MX")
_MODES = ("observada", "declarada")
_CONDITIONS = (
    "pendiente_decision_agente",
    "operativa",
    "esperando_observacion",
    "publicacion_previa_desconocida",
    "registro_no_operable",
    "publicacion_bloqueada",
    "publicacion_fallida",
)
_MILESTONES = ("intencion_aceptada", "contenido_deseado_persistido", "contenido_publicado")
_TERMINALS = (
    "publicada",
    "sustituida",
    "publicacion_fallida",
    "objetivo_incompatible",
    "objetivo_eliminado",
)
_DIAGNOSTICS = (
    "esperando_observacion",
    "publicacion_pendiente",
    "publicacion_previa_desconocida",
    "publicacion_bloqueada",
    "publicacion_fallida",
    "registro_no_operable",
)
_MAX_VERSION = (1 << 64) - 1


@dataclass(frozen=True, slots=True)
class DdnsRecordState:
    """Describe an observed or declared DNS record value returned by the server."""

    record_type: str
    mode: str
    value: str | None
    priority: int | None = None


@dataclass(frozen=True, slots=True)
class DdnsTimestamps:
    """Expose the recorded lifecycle times of a concession and its current intention."""

    created_at: datetime
    updated_at: datetime
    accepted_at: datetime | None
    persisted_at: datetime | None
    published_at: datetime | None
    completed_at: datetime | None


@dataclass(frozen=True, slots=True)
class DdnsConcession:
    """Hold a concession's exact version, allowed modes and current publication state."""

    id: UUID
    version: int
    name: str
    record_type: str
    modes: tuple[str, ...]
    decision: str
    mode: str | None
    condition: str
    desired_state: DdnsRecordState | None
    published_state: DdnsRecordState | None
    milestone: str | None
    terminal: str | None
    attempts_used: int
    attempts_remaining: int
    diagnostic: str | None
    timestamps: DdnsTimestamps


@dataclass(frozen=True, slots=True)
class DdnsPage:
    """Return one page of concessions and its opaque continuation token."""

    request_id: str
    server_time: datetime
    concessions: tuple[DdnsConcession, ...]
    limit: int
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class DdnsDesiredState:
    """Build a validated observed or declared state for a DDNS intention."""

    record_type: str | None
    value: str | None = None
    priority: int | None = None

    def __post_init__(self) -> None:
        """Normalize the record value and reject incompatible fields immediately."""
        if self.record_type is None:
            if self.value is not None or self.priority is not None:
                raise ValueError("Observed mode cannot declare a record value")
            return
        if self.record_type not in _RECORD_TYPES or self.value is None:
            raise ValueError("A declared DNS record requires a type and value")
        if self.record_type == "MX":
            if type(self.priority) is not int or not 0 <= self.priority <= 65535:
                raise ValueError("MX priority must be an integer from 0 to 65535")
            if self.value == "." and self.priority != 0:
                raise ValueError("Null MX requires priority zero")
        elif self.priority is not None:
            raise ValueError("Only MX records carry a priority")
        if self.record_type in ("A", "AAAA"):
            value = _normalize_ip(self.value, 4 if self.record_type == "A" else 6)
        else:
            value = _dns_name(self.value, root_allowed=self.record_type == "MX")
        object.__setattr__(self, "value", value)

    @classmethod
    def observed(cls) -> "DdnsDesiredState":
        """Ask the server to use an address observed by a subsequent heartbeat."""
        return cls(None)

    @classmethod
    def ipv4(cls, address: str) -> "DdnsDesiredState":
        """Declare a single IPv4 address for an A record."""
        return cls("A", address)

    @classmethod
    def ipv6(cls, address: str) -> "DdnsDesiredState":
        """Declare a single unscoped IPv6 address for an AAAA record."""
        return cls("AAAA", address)

    @classmethod
    def cname(cls, target: str) -> "DdnsDesiredState":
        """Declare an absolute target for a CNAME record."""
        return cls("CNAME", target)

    @classmethod
    def mx(cls, target: str, priority: int) -> "DdnsDesiredState":
        """Declare an MX target, including a root target with priority zero for Null MX."""
        return cls("MX", target, priority)

    def _body(self) -> dict:
        """Serialize the desired record without a type discriminator on the wire."""
        if self.record_type is None:
            return {"modo": "observada"}
        key = {"A": "direccionIpv4", "AAAA": "direccionIpv6", "CNAME": "destino", "MX": "destino"}[
            self.record_type
        ]
        value = {key: self.value}
        if self.record_type == "MX":
            value["prioridad"] = self.priority
        return {"modo": "declarada", "valor": value}


@dataclass(frozen=True, slots=True)
class DdnsIntention:
    """Identify one replayable intention against an exact concession version."""

    concession_id: UUID
    expected_version: int
    desired_state: DdnsDesiredState
    request_id: UUID = field(default_factory=new_request_id)

    def __post_init__(self) -> None:
        """Validate immutable identifiers, version and desired state at construction."""
        for item in (self.concession_id, self.request_id):
            if not isinstance(item, UUID) or item.version != 7 or item.variant != RFC_4122:
                raise ValueError("DDNS identifiers must be UUIDv7")
        if type(self.expected_version) is not int or not 0 <= self.expected_version <= _MAX_VERSION:
            raise ValueError("The expected concession version must be an unsigned 64-bit integer")
        if not isinstance(self.desired_state, DdnsDesiredState):
            raise TypeError("A DDNS desired state is required")

    @classmethod
    def for_concession(cls, concession: DdnsConcession, state: DdnsDesiredState) -> "DdnsIntention":
        """Match a desired state to a concession's record type and allowed modes."""
        if state.record_type is None:
            allowed = concession.record_type in ("A", "AAAA") and "observada" in concession.modes
        else:
            allowed = (
                state.record_type == concession.record_type and "declarada" in concession.modes
            )
        if not allowed:
            raise ValueError("The desired state is incompatible with the concession")
        return cls(concession.id, concession.version, state)

    def _body(self) -> dict:
        """Build the same wire identity, version and desired state on every call."""
        return {
            "solicitudId": str(self.request_id),
            "versionEsperada": str(self.expected_version),
            "estadoDeseado": self.desired_state._body(),
        }


@dataclass(frozen=True, slots=True)
class DdnsIntentionResult:
    """Describe accepted or repeated work and its reported publication milestone."""

    request_id: str
    server_time: datetime
    outcome: str
    version: int
    milestone: str | None
    condition: str | None
    terminal: str | None
    desired_state: DdnsRecordState

    @property
    def is_published(self) -> bool:
        """Return true only when the server reports a published terminal state."""
        return self.terminal == "publicada"


def _read_uuid7(value: dict, key: str) -> UUID:
    """Read a canonical version-7 identifier suitable for use as a path segment."""
    guid = read_guid(value, key)
    if guid.version != 7 or guid.variant != RFC_4122 or str(guid) != value[key]:
        raise ProtocolError(f"Invalid response field: {key}")
    return guid


def _read_version(value: dict, key: str) -> int:
    """Decode a canonical decimal uint64 without using floating-point arithmetic."""
    decimal = text(value, key, 1, 20)
    if not re.fullmatch(r"0|[1-9][0-9]*", decimal) or int(decimal) > _MAX_VERSION:
        raise ProtocolError(f"Invalid response field: {key}")
    return int(decimal)


def _nullable_choice(value: dict, key: str, choices: tuple[str, ...]) -> str | None:
    """Read an explicitly nullable wire enumeration."""
    return None if value[key] is None else choice(value, key, *choices)


def _normalize_ip(value: str, version: int) -> str:
    """Normalize a single IP address of the requested version without a scope ID."""
    if not isinstance(value, str) or "%" in value:
        raise ValueError("A DNS record address must be an unscoped IP address")
    address = ip_address(value)
    if address.version != version:
        raise ValueError("The IP version does not match the DNS record type")
    return str(address)


def _dns_name(value: str, *, root_allowed: bool = False) -> str:
    """Return an absolute IDNA hostname with lowercase labels and a trailing dot."""
    if root_allowed and value == ".":
        return value
    if not isinstance(value, str):
        raise ValueError("A DNS target must be a string")
    result = value.removesuffix(".").encode("idna").decode("ascii").lower() + "."
    if len(result) > 254 or any(
        not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
        for label in result[:-1].split(".")
    ):
        raise ValueError("Invalid DNS target")
    return result


def _parse_record_state(value: object) -> DdnsRecordState | None:
    """Validate the mode and value of a nullable observed or declared state."""
    if value is None:
        return None
    state = require_fields(value, "tipo modo valor")
    record = choice(state, "tipo", *_RECORD_TYPES)
    mode = choice(state, "modo", *_MODES)
    if mode == "observada" and record not in ("A", "AAAA"):
        raise ProtocolError("Observed mode requires an address record")
    if mode == "observada" and state["valor"] is None:
        # The concession can enter observed mode before a heartbeat supplies the address.
        return DdnsRecordState(record, mode, None)
    priority = None
    try:
        if record in ("A", "AAAA"):
            version = 4 if record == "A" else 6
            key = "direccionIpv4" if version == 4 else "direccionIpv6"
            item = text(require_fields(state["valor"], key), key)
            _normalize_ip(item, version)
        else:
            is_mx = record == "MX"
            fields = require_fields(state["valor"], "destino prioridad" if is_mx else "destino")
            item = text(fields, "destino")
            priority = integer(fields, "prioridad", 0, 65535) if is_mx else None
            if _dns_name(item, root_allowed=is_mx) != item or (item == "." and priority != 0):
                raise ValueError("Invalid canonical DNS name")
    except ValueError:
        raise ProtocolError("Invalid response field: valor") from None
    return DdnsRecordState(record, mode, item, priority)


def _parse_timestamps(value: object) -> DdnsTimestamps:
    """Parse mandatory timestamps and the four nullable lifecycle milestones."""
    optional = (
        "intencionAceptadaEnUtc",
        "contenidoPersistidoEnUtc",
        "contenidoPublicadoEnUtc",
        "terminadaEnUtc",
    )
    fields = require_fields(value, "concesionCreadaEnUtc actualizadaEnUtc " + " ".join(optional))
    return DdnsTimestamps(
        read_time(fields, "concesionCreadaEnUtc"),
        read_time(fields, "actualizadaEnUtc"),
        *(read_time(fields, key) if fields[key] is not None else None for key in optional),
    )


def _parse_concession(value: object) -> DdnsConcession:
    """Validate all fields of a concession before exposing its current state."""
    row = require_fields(
        value,
        "concesionId registro capacidades version decision modo condicion estadoDeseado "
        "estadoPublicado progreso intentos diagnostico timestamps",
    )
    record = require_fields(row["registro"], "nombre tipo")
    modes = require_fields(row["capacidades"], "modos")["modos"]
    if (
        not isinstance(modes, list)
        or not modes
        or any(mode not in _MODES for mode in modes)
        or len(set(modes)) != len(modes)
    ):
        raise ProtocolError("Invalid response field: modos")
    progress = require_fields(row["progreso"], "hito terminal")
    attempts = require_fields(row["intentos"], "consumidos restantes")
    return DdnsConcession(
        _read_uuid7(row, "concesionId"),
        _read_version(row, "version"),
        text(record, "nombre"),
        choice(record, "tipo", *_RECORD_TYPES),
        tuple(modes),
        choice(row, "decision", *_CONDITIONS[:2]),
        _nullable_choice(row, "modo", _MODES),
        choice(row, "condicion", *_CONDITIONS),
        _parse_record_state(row["estadoDeseado"]),
        _parse_record_state(row["estadoPublicado"]),
        _nullable_choice(progress, "hito", _MILESTONES),
        _nullable_choice(progress, "terminal", _TERMINALS),
        integer(attempts, "consumidos", 0, 3),
        integer(attempts, "restantes", 0, 3),
        _nullable_choice(row, "diagnostico", _DIAGNOSTICS),
        _parse_timestamps(row["timestamps"]),
    )


def parse_ddns_page(value: dict) -> DdnsPage:
    """Read one page including an empty result and a lossless cursor."""
    require_fields(value, "ok requestId serverTimeUtc concesiones paginacion")
    page = require_fields(value["paginacion"], "limite siguienteCursor")
    cursor = nullable_text(page, "siguienteCursor")
    if not isinstance(value["concesiones"], list) or cursor == "":
        raise ProtocolError("Invalid DDNS page or cursor")
    return DdnsPage(
        text(value, "requestId"),
        read_time(value, "serverTimeUtc"),
        tuple(_parse_concession(item) for item in value["concesiones"]),
        integer(page, "limite", 1, 500),
        cursor,
    )


def parse_ddns_intention_result(value: dict) -> DdnsIntentionResult:
    """Validate the result profile before exposing its outcome or publication state."""
    require_fields(
        value,
        "ok requestId serverTimeUtc perfil versionContrato resultado version hito condicion "
        "terminal error estadoDeseado",
    )
    choice(value, "perfil", "ddns_agentes@1/resultado")
    integer(value, "versionContrato", 1, 1)
    state = _parse_record_state(value["estadoDeseado"])
    if value["error"] is not None or state is None:
        raise ProtocolError("Invalid successful DDNS intention result")
    return DdnsIntentionResult(
        text(value, "requestId"),
        read_time(value, "serverTimeUtc"),
        choice(value, "resultado", "aceptada", "repetida", "convergente", "sin_cambios"),
        _read_version(value, "version"),
        _nullable_choice(value, "hito", _MILESTONES),
        _nullable_choice(value, "condicion", _CONDITIONS),
        _nullable_choice(value, "terminal", _TERMINALS),
        state,
    )
