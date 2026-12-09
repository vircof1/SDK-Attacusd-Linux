"""Python SDK for Sentinelia agents."""

from ._client import AgentClient
from ._control import AgentState, Configuration, HeartbeatReceipt
from ._ownership import AgentAlreadyRunningError
from ._protocol import ApiError, ProtocolError, ValidationIssue
from ._storage_fault import StorageFault, StorageUnavailableError
from ._version import __version__
from .buffer import (
    BufferIdentityError,
    BufferOwnershipError,
    BufferStats,
    DurableTelemetryBuffer,
    EnqueueResult,
    LocalEnqueueResult,
    LocalObservation,
    LocalSignal,
    LocalTelemetryCounts,
    RejectedObservation,
    SignalPriority,
    TelemetryBatch,
)
from .ddns import (
    DdnsConcession,
    DdnsDesiredState,
    DdnsIntention,
    DdnsIntentionResult,
    DdnsPage,
    DdnsRecordState,
    DdnsTimestamps,
)
from .health import STATUS_AGENT_CATEGORY, STATUS_AGENT_KEY, ServiceHealth
from .options import AgentOptions
from .telemetry import (
    IngestionResult,
    ObservationRejection,
    SignalDefinition,
    TelemetryCatalog,
    TelemetryObservation,
    TelemetryOrigin,
    TelemetryQuality,
    TelemetrySeverity,
    TelemetryType,
)

__all__ = [
    "AgentAlreadyRunningError",
    "AgentClient",
    "AgentOptions",
    "AgentState",
    "ApiError",
    "BufferIdentityError",
    "BufferOwnershipError",
    "BufferStats",
    "Configuration",
    "DdnsConcession",
    "DdnsDesiredState",
    "DdnsIntention",
    "DdnsIntentionResult",
    "DdnsPage",
    "DdnsRecordState",
    "DdnsTimestamps",
    "DurableTelemetryBuffer",
    "EnqueueResult",
    "HeartbeatReceipt",
    "IngestionResult",
    "LocalEnqueueResult",
    "LocalObservation",
    "LocalSignal",
    "LocalTelemetryCounts",
    "ObservationRejection",
    "ProtocolError",
    "RejectedObservation",
    "ServiceHealth",
    "SignalDefinition",
    "SignalPriority",
    "StorageFault",
    "StorageUnavailableError",
    "TelemetryBatch",
    "TelemetryCatalog",
    "TelemetryObservation",
    "TelemetryOrigin",
    "TelemetryQuality",
    "TelemetrySeverity",
    "TelemetryType",
    "ValidationIssue",
    "STATUS_AGENT_CATEGORY",
    "STATUS_AGENT_KEY",
    "__version__",
]
