"""Validate and freeze typed observations before they enter durable storage."""

import math
from dataclasses import InitVar, dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from uuid import RFC_4122, UUID

import simplejson

from ._control import Coordination, parse_coordination
from ._protocol import (
    ProtocolError,
    boolean,
    integer,
    nullable_text,
    read_guid,
    read_time,
    require_fields,
    text,
)
from .health import _require_regular_signal


class TelemetryType(StrEnum):
    """Map English type names onto the seven contractual wire discriminators."""

    NUMBER = "numero"
    BOOLEAN = "booleano"
    TEXT = "texto"
    STATE = "estado"
    JSON = "json"
    DURATION = "duracion"
    UTC_MOMENT = "momento_utc"


class TelemetryQuality(StrEnum):
    """Describe the quality of an observation as declared by its producer."""

    VALID = "valida"
    PARTIAL = "parcial"
    ESTIMATED = "estimada"
    STALE = "obsoleta"
    READ_ERROR = "error_lectura"
    UNKNOWN = "desconocida"


class TelemetrySeverity(StrEnum):
    """Describe producer severity without implying a server alert rule."""

    INFO = "info"
    WARNING = "aviso"
    CRITICAL = "critica"
    UNKNOWN = "desconocida"


class TelemetryOrigin(StrEnum):
    """Explain how the observation originated."""

    DIRECT = "directa"
    CALCULATED = "calculada"
    FORWARDED = "reenviada"
    MANUAL = "manual"
    UNKNOWN = "desconocida"


_VALUE_FIELDS = {
    TelemetryType.NUMBER: "valorNumero",
    TelemetryType.BOOLEAN: "valorBooleano",
    TelemetryType.TEXT: "valorTexto",
    TelemetryType.STATE: "valorEstado",
    TelemetryType.JSON: "valorJson",
    TelemetryType.DURATION: "valorDuracion",
    TelemetryType.UTC_MOMENT: "valorMomentoUtc",
}
_MAX_DURATION = Decimal("1.7976931348623157e308")


def encode_telemetry(value: object, *, sort_keys: bool = False) -> bytes:
    """Encode strict JSON while retaining Decimal values as numeric literals."""
    try:
        _validate_json(value)
        return simplejson.dumps(
            value, ensure_ascii=False, separators=(",", ":"), use_decimal=True,
            allow_nan=False, sort_keys=sort_keys,
        ).encode("utf-8")
    except RecursionError:
        raise ValueError("Telemetry JSON is cyclic or too deeply nested") from None


def decode_telemetry(value: bytes) -> object:
    """Read frozen JSON without converting fractional values to floats."""
    return simplejson.loads(value, use_decimal=True, allow_nan=False)


def _validate_json(value: object) -> None:
    """Require string object keys and finite numbers even in nested metadata."""
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("Telemetry JSON keys must be strings")
            _validate_json(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _validate_json(item)
    elif isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Telemetry numbers must be finite")
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Telemetry numbers must be finite")
    elif value is not None and not isinstance(value, (str, int)):
        raise ValueError("Unsupported telemetry JSON value")


def format_utc(value: datetime, *, exact_seconds: bool = False) -> str:
    """Normalize an aware timestamp and enforce whole seconds for UTC moments."""
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("Telemetry timestamps require an explicit time zone")
    normalized = value.astimezone(UTC)
    if exact_seconds and (normalized.year < 1000 or normalized.microsecond):
        raise ValueError("A UTC moment requires a year of at least 1000 and whole seconds")
    return normalized.isoformat().replace("+00:00", "Z")


def _checked_text(value: object, minimum: int, maximum: int, label: str) -> str:
    """Enforce limits in Unicode code points and reject invalid UTF-8 text."""
    if not isinstance(value, str) or not minimum <= len(value) <= maximum:
        raise ValueError(f"Invalid {label} length")
    value.encode("utf-8")
    return value


def _json_object(value: object) -> dict:
    """Copy a bounded JSON object using the same codec that will put it on the wire."""
    if not isinstance(value, dict):
        raise ValueError("The telemetry value must be a JSON object")
    encoded = encode_telemetry(value)
    if len(encoded.decode("utf-8")) > 2048:
        raise ValueError("Serialized telemetry JSON exceeds 2048 characters")
    return decode_telemetry(encoded)


def _signal_fields(
    category: str, key: str, kind: TelemetryType, tag: str | None, unit: str | None
) -> dict:
    """Validate the shared signal identity and type-specific unit rules."""
    fields = {
        "categoria": _checked_text(category, 1, 64, "category"),
        "clave": _checked_text(key, 1, 128, "key"),
        "tipoDato": kind.value,
    }
    if tag is not None:
        fields["tag"] = _checked_text(tag, 1, 128, "tag")
    if unit is not None:
        fields["unidad"] = _checked_text(unit, 0, 32, "unit")
    if (kind is TelemetryType.DURATION and unit not in (None, "", "s")) or (
        kind is TelemetryType.UTC_MOMENT and unit
    ):
        raise ValueError("The unit does not match the telemetry type")
    return fields


def _observation_value(kind: TelemetryType, value: object) -> object:
    """Return the single JSON value permitted by the observation discriminator."""
    if kind is TelemetryType.BOOLEAN:
        if type(value) is not bool:
            raise ValueError("A boolean observation requires a bool")
        return value
    if kind in (TelemetryType.TEXT, TelemetryType.STATE):
        return _checked_text(
            value, 1, 2048 if kind is TelemetryType.TEXT else 128, "observation value"
        )
    if kind is TelemetryType.JSON:
        return _json_object(value)
    if kind is TelemetryType.UTC_MOMENT:
        return format_utc(value, exact_seconds=True)
    if type(value) not in (int, float, Decimal):
        raise ValueError("A numeric observation requires int, float or Decimal")
    _validate_json(value)
    if kind is TelemetryType.NUMBER:
        return value
    duration = Decimal(str(value))
    if not 0 <= duration <= _MAX_DURATION:
        raise ValueError("Duration seconds are outside the allowed range")
    parts = duration.as_tuple()
    extra = -4 - parts.exponent
    if duration and extra > 0 and (extra >= len(parts.digits) or any(parts.digits[-extra:])):
        raise ValueError("Duration seconds require at most four decimal places")
    return duration


@dataclass(frozen=True, slots=True)
class SignalDefinition:
    """Describe the stable identity, value type and unit of one telemetry signal."""

    category: str
    key: str
    data_type: TelemetryType
    tag: str | None = None
    unit: str | None = None
    human_name: str | None = None
    description: str | None = None
    metadata: InitVar[dict | None] = None
    _wire: bytes = field(init=False, repr=False)

    def __post_init__(self, metadata: dict | None) -> None:
        """Validate the definition and freeze any caller-provided metadata."""
        kind = TelemetryType(self.data_type)
        object.__setattr__(self, "data_type", kind)
        body = _signal_fields(self.category, self.key, kind, self.tag, self.unit)
        if self.human_name is not None:
            body["nombreHumano"] = _checked_text(self.human_name, 0, 128, "human name")
        if self.description is not None:
            body["descripcion"] = _checked_text(self.description, 0, 512, "description")
        if metadata is not None:
            body["metadatos"] = _json_object(metadata)
        object.__setattr__(self, "_wire", encode_telemetry(body))

    @property
    def payload(self) -> bytes:
        """Return the immutable serialized signal definition."""
        return self._wire


@dataclass(frozen=True, slots=True)
class TelemetryCatalog:
    """Declare up to 500 signal definitions with an optional opaque revision."""

    signals: tuple[SignalDefinition, ...]
    revision: str | None = None
    _wire: bytes = field(init=False, repr=False)

    def __post_init__(self) -> None:
        """Validate the catalog and take an immutable snapshot of its definitions."""
        signals = tuple(self.signals)
        if not 1 <= len(signals) <= 500 or any(
            not isinstance(item, SignalDefinition) for item in signals
        ):
            raise ValueError("A telemetry catalog requires 1 to 500 signal definitions")
        for item in signals:
            _require_regular_signal(item.category, item.key)
        object.__setattr__(self, "signals", signals)
        body = {"senales": [decode_telemetry(item.payload) for item in signals]}
        if self.revision is not None:
            body["revision"] = _checked_text(self.revision, 0, 120, "catalog revision")
        object.__setattr__(self, "_wire", encode_telemetry(body))

    @property
    def payload(self) -> bytes:
        """Return the immutable serialized catalog."""
        return self._wire


@dataclass(frozen=True, slots=True)
class TelemetryObservation:
    """Freeze one observation and retain its original observation time."""

    definition: SignalDefinition
    value: InitVar[object]
    observed_at: datetime
    quality: TelemetryQuality = TelemetryQuality.VALID
    severity: TelemetrySeverity = TelemetrySeverity.INFO
    origin: TelemetryOrigin = TelemetryOrigin.DIRECT
    valid_until: datetime | None = None
    detail: str | None = None
    metadata: InitVar[dict | None] = None
    include_definition: bool = False
    _wire: bytes = field(init=False, repr=False)

    def __post_init__(self, value: object, metadata: dict | None) -> None:
        """Validate value, timestamps and optional evidence before serialization."""
        if not isinstance(self.definition, SignalDefinition):
            raise TypeError("A signal definition is required")
        signal = self.definition
        body = _signal_fields(
            signal.category, signal.key, signal.data_type, signal.tag, signal.unit
        )
        body[_VALUE_FIELDS[signal.data_type]] = _observation_value(signal.data_type, value)
        body["observadoEnUtc"] = format_utc(self.observed_at)
        body["calidad"] = TelemetryQuality(self.quality).value
        body["severidadDeclarada"] = TelemetrySeverity(self.severity).value
        body["origen"] = TelemetryOrigin(self.origin).value
        if self.valid_until is not None:
            body["vigenteHastaUtc"] = format_utc(self.valid_until)
        if self.detail is not None:
            body["detalleHumano"] = _checked_text(self.detail, 0, 512, "observation detail")
        if metadata is not None:
            body["metadatos"] = _json_object(metadata)
        if self.include_definition:
            body["definicionSenal"] = decode_telemetry(signal.payload)
        # Snapshot the payload so later mutations to the caller's metadata cannot affect replay.
        object.__setattr__(self, "_wire", encode_telemetry(body))

    @property
    def payload(self) -> bytes:
        """Return immutable UTF-8 bytes ready for the durable buffer."""
        return self._wire


@dataclass(frozen=True, slots=True)
class ObservationRejection:
    """Describe one rejected index in the immutable batch order."""

    index: int
    code: str
    message: str
    field: str | None


@dataclass(frozen=True, slots=True)
class IngestionResult:
    """Report ingestion or a permanent HTTP rejection, separate from processing rules."""

    batch_id: UUID
    request_id: str | None
    server_time: datetime | None
    received_at: datetime | None
    accepted: int
    rejected: int
    errors: tuple[ObservationRejection, ...]
    coordination: Coordination | None


def parse_ingestion(value: dict, expected_id: UUID, expected_count: int) -> IngestionResult:
    """Require consistent counts, unique positions and the exact durable batch ID."""
    require_fields(
        value,
        "ok resultado requestId telemetriaRequestId serverTimeUtc recibidoEnUtc aceptadas rechazadas errores",
        "coordinacion",
    )
    batch_id = read_guid(value, "telemetriaRequestId")
    if (
        batch_id != expected_id
        or batch_id.variant != RFC_4122
        or batch_id.version != 7
        or str(batch_id) != value["telemetriaRequestId"]
    ):
        raise ProtocolError("The ingestion result does not match the pending batch")
    accepted = integer(value, "aceptadas", 0, 500)
    rejected = integer(value, "rechazadas", 0, 500)
    outcome = "aceptado" if rejected == 0 else "rechazado" if accepted == 0 else "parcial"
    records = value["errores"]
    if (
        not 1 <= expected_count <= 500
        or accepted + rejected != expected_count
        or boolean(value, "ok") != (rejected == 0)
        or text(value, "resultado") != outcome
        or not isinstance(records, list)
        or len(records) != rejected
    ):
        raise ProtocolError("The ingestion result has inconsistent counts or outcome")
    errors = []
    positions = set()
    for record in records:
        row = require_fields(record, "indice code message", "campo")
        index = integer(row, "indice", 0, expected_count - 1)
        # Settlement treats every index absent from the rejection list as accepted.
        if index in positions:
            raise ProtocolError("The ingestion result repeats a rejection index")
        positions.add(index)
        errors.append(
            ObservationRejection(
                index,
                text(row, "code", 0, 80),
                text(row, "message", 0, 255),
                nullable_text(row, "campo", 120),
            )
        )
    coordination = (
        parse_coordination(value["coordinacion"], heartbeat=True)
        if "coordinacion" in value
        else None
    )
    return IngestionResult(
        batch_id,
        text(value, "requestId"),
        read_time(value, "serverTimeUtc"),
        read_time(value, "recibidoEnUtc"),
        accepted,
        rejected,
        tuple(errors),
        coordination,
    )
