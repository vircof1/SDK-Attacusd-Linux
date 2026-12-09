"""Typed values and validation for the agent control protocol."""

from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from ._protocol import (
    ProtocolError,
    boolean,
    choice,
    integer,
    nullable_integer,
    nullable_text,
    read_guid,
    read_time,
    require_fields,
    text,
)


@dataclass(frozen=True, slots=True)
class AgentIdentity:
    """Identify the agent and its associated tenant, company and site."""

    id: int
    guid: UUID
    name: str
    tenant_id: int
    company_id: int
    site_id: int
    administrative_state: str
    access_state: str

    @classmethod
    def parse(cls, value: object) -> "AgentIdentity":
        """Validate the identity object before any session or policy update."""
        fields = require_fields(
            value, "id guid nombre tenantId empresaId sitioId estadoAdministrativo estadoAcceso"
        )
        return cls(
            integer(fields, "id", 1),
            read_guid(fields, "guid"),
            text(fields, "nombre"),
            integer(fields, "tenantId", 1),
            integer(fields, "empresaId", 1),
            integer(fields, "sitioId", 1),
            choice(fields, "estadoAdministrativo", "activo", "deshabilitado"),
            choice(fields, "estadoAcceso", "normal", "cuarentena"),
        )


@dataclass(frozen=True, slots=True)
class SessionState:
    """Describe a live session without exposing its credential."""

    id: str
    expires_in_seconds: int
    renew_before_seconds: int

    @classmethod
    def parse(cls, value: object, *, token: bool = False, previous: bool = False) -> "SessionState":
        """Validate metadata and allow credential fields only on token-issuing routes."""
        required = "sessionId expiresInSeconds renewBeforeSeconds"
        if token:
            required += " sessionToken"
        if previous:
            required += " previousSessionId"
        fields = require_fields(value, required)
        return cls(
            text(fields, "sessionId", 1, 96),
            integer(fields, "expiresInSeconds", 1 if token else 0),
            integer(fields, "renewBeforeSeconds", 1),
        )


@dataclass(frozen=True, slots=True)
class SessionGrant:
    """Carry validated login or refresh metadata and its private session token."""

    request_id: str
    server_time: datetime
    agent: AgentIdentity
    session: SessionState
    life_state: str
    period_id: int | None
    token: str = field(repr=False)
    coordination: "Coordination | None" = None


@dataclass(frozen=True, slots=True)
class LiveContext:
    """Hold correlated metadata shared by authenticated control responses."""

    request_id: str
    server_time: datetime
    agent: AgentIdentity
    session: SessionState


@dataclass(frozen=True, slots=True)
class AgentState:
    """Expose current server state without changing deadlines or policy in the client."""

    context: LiveContext
    life_state: str
    last_heartbeat_at: datetime | None
    last_boot_id: str | None
    last_sequence: int | None


@dataclass(frozen=True, slots=True)
class LifePolicy:
    """Expose the server's recommended heartbeat and session timing."""

    heartbeat_interval_seconds: int
    heartbeat_grace_seconds: int
    session_ttl_seconds: int
    refresh_before_seconds: int


@dataclass(frozen=True, slots=True)
class Capability:
    """Describe a feature declared in the effective agent configuration."""

    code: str
    enabled: bool
    description: str | None


@dataclass(frozen=True, slots=True)
class Configuration:
    """Represent one validated configuration snapshot and its opaque revisions."""

    revision: str | None
    policy_revision: str | None
    generated_at: datetime
    life_policy: LifePolicy
    capabilities: tuple[Capability, ...]


@dataclass(frozen=True, slots=True)
class Coordination:
    """Describe requests to refresh configuration, policy or session."""

    requires_configuration: bool
    requires_policy: bool
    configuration_revision: str | None
    policy_revision: str | None
    action: str | None = None
    requires_session_refresh: bool = False


@dataclass(frozen=True, slots=True)
class HeartbeatReceipt:
    """Record the acknowledged sequence, life state and server coordination."""

    context: LiveContext
    sequence: int
    received_at: datetime
    clock_offset_ms: int | None
    life_state: str
    period_id: int | None
    received_count: int
    latest_sequence: int | None
    coordination: Coordination


def read_life_state(value: dict) -> str:
    """Read the life state shared by login, refresh, heartbeat and state queries."""
    return choice(
        value,
        "estadoVidaPol",
        "nunca_conectado",
        "vivo",
        "silencioso",
        "inconsistente_relogin_requerido",
    )


def read_bearer(value: dict) -> str:
    """Read an opaque token and reject characters unsafe in an HTTP header."""
    token = text(value, "sessionToken", 32)
    if not token.isascii() or any(not 33 <= ord(char) <= 126 for char in token):
        raise ProtocolError("Invalid response field: sessionToken")
    return token


def parse_session_grant(
    value: dict,
    *,
    expected_id: str,
    expected_agent: UUID,
    previous_session: str | None = None,
) -> SessionGrant:
    """Validate and correlate a token-issuing response before accepting its token."""
    refresh = previous_session is not None
    require_fields(
        value, "ok requestId serverTimeUtc agente sesion pol" + (" coordinacion" if refresh else "")
    )
    request_id = text(value, "requestId")
    agent = AgentIdentity.parse(value["agente"])
    if request_id != expected_id or agent.guid != expected_agent:
        raise ProtocolError("Session response does not match the request or agent")
    pol = require_fields(value["pol"], "estadoVidaPol", "periodoId")
    session = SessionState.parse(value["sesion"], token=True, previous=refresh)
    if refresh and text(value["sesion"], "previousSessionId", 1, 96) != previous_session:
        raise ProtocolError("Refresh response does not match the previous session")
    return SessionGrant(
        request_id,
        read_time(value, "serverTimeUtc"),
        agent,
        session,
        read_life_state(pol),
        integer(pol, "periodoId", 1) if pol.get("periodoId") is not None else None,
        read_bearer(value["sesion"]),
        parse_coordination(value["coordinacion"], heartbeat=False) if refresh else None,
    )


def parse_live_context(
    value: dict, fields: str, expected_agent: UUID, expected_session: str
) -> LiveContext:
    """Require the expected agent and session before returning authenticated metadata."""
    require_fields(value, "ok requestId serverTimeUtc agente sesion " + fields)
    agent = AgentIdentity.parse(value["agente"])
    session = SessionState.parse(value["sesion"])
    if agent.guid != expected_agent or session.id != expected_session:
        raise ProtocolError("Response does not match the active agent and session")
    return LiveContext(text(value, "requestId"), read_time(value, "serverTimeUtc"), agent, session)


def parse_agent_state(value: dict, expected_agent: UUID, expected_session: str) -> AgentState:
    """Validate the identity, session and optional life-state data returned by /me."""
    context = parse_live_context(value, "pol", expected_agent, expected_session)
    pol = require_fields(value["pol"], "estadoVidaPol", "ultimoHeartbeatUtc ultimoBootId ultimoSeq")
    return AgentState(
        context,
        read_life_state(pol),
        read_time(pol, "ultimoHeartbeatUtc") if pol.get("ultimoHeartbeatUtc") is not None else None,
        nullable_text(pol, "ultimoBootId"),
        nullable_integer(pol, "ultimoSeq"),
    )


def parse_configuration(
    value: dict, expected_agent: UUID, expected_session: str
) -> tuple[LiveContext, Configuration]:
    """Validate configuration and every capability before applying the snapshot."""
    context = parse_live_context(value, "configuracion", expected_agent, expected_session)
    fields = require_fields(
        value["configuracion"],
        "revisionConfiguracion revisionPolitica generadaEnUtc politicaVida capacidades",
    )
    policy = require_fields(
        fields["politicaVida"],
        "heartbeatIntervalSeconds heartbeatGraceSeconds sessionTtlSeconds refreshBeforeSeconds",
    )
    declared = fields["capacidades"]
    if not isinstance(declared, list):
        raise ProtocolError("Invalid response field: capacidades")
    capabilities = []
    for item in declared:
        capability = require_fields(item, "codigo habilitada descripcion")
        code = choice(
            capability,
            "codigo",
            "heartbeat",
            "session_refresh",
            "effective_configuration",
            "telemetry",
            "logs",
            "commands",
            "dynamic_dns",
        )
        capabilities.append(
            Capability(
                code,
                boolean(capability, "habilitada"),
                nullable_text(capability, "descripcion", 255),
            )
        )
    return context, Configuration(
        nullable_text(fields, "revisionConfiguracion", 120),
        nullable_text(fields, "revisionPolitica", 120),
        read_time(fields, "generadaEnUtc"),
        LifePolicy(
            *(
                integer(policy, key, 1)
                for key in (
                    "heartbeatIntervalSeconds",
                    "heartbeatGraceSeconds",
                    "sessionTtlSeconds",
                    "refreshBeforeSeconds",
                )
            )
        ),
        tuple(capabilities),
    )


def parse_coordination(value: object, *, heartbeat: bool) -> Coordination:
    """Validate the coordination envelope for a heartbeat or a session renewal."""
    keys = (
        "requiereConfiguracion requierePolitica revisionConfiguracionActual revisionPoliticaActual"
    )
    fields = require_fields(value, keys + (" accion requiereRefreshSesion" if heartbeat else ""))
    return Coordination(
        boolean(fields, "requiereConfiguracion"),
        boolean(fields, "requierePolitica"),
        nullable_text(fields, "revisionConfiguracionActual", 120),
        nullable_text(fields, "revisionPoliticaActual", 120),
        choice(fields, "accion", "continue", "refresh_session", "refresh_config", "login_required")
        if heartbeat
        else None,
        boolean(fields, "requiereRefreshSesion") if heartbeat else False,
    )


def parse_heartbeat(
    value: dict, expected_agent: UUID, expected_session: str, sequence: int
) -> HeartbeatReceipt:
    """Validate the whole response and acknowledge only the sequence that was sent."""
    context = parse_live_context(
        value, "heartbeat pol coordinacion", expected_agent, expected_session
    )
    receipt = require_fields(value["heartbeat"], "seqAceptado recibidoEnUtc desfaseClienteMs")
    if integer(receipt, "seqAceptado") != sequence:
        raise ProtocolError("Heartbeat response does not match the sent sequence")
    pol = require_fields(value["pol"], "estadoVidaPol periodoId heartbeatsRecibidos ultimoSeq")
    return HeartbeatReceipt(
        context,
        sequence,
        read_time(receipt, "recibidoEnUtc"),
        nullable_integer(receipt, "desfaseClienteMs", -(1 << 63)),
        read_life_state(pol),
        nullable_integer(pol, "periodoId", 1),
        integer(pol, "heartbeatsRecibidos"),
        nullable_integer(pol, "ultimoSeq"),
        parse_coordination(value["coordinacion"], heartbeat=True),
    )
