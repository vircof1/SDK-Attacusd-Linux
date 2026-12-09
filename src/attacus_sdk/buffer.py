"""Store telemetry with one SQLite owner and an off-loop database worker."""

import asyncio
import fcntl
import os
import sqlite3
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import IntEnum
from hashlib import sha256
from pathlib import Path
from uuid import RFC_4122, UUID, uuid4

from ._ids import new_request_id
from ._protocol import read_time
from ._storage_fault import StorageFault, StorageUnavailableError, classify_storage_error
from .health import _require_regular_signal
from .options import normalize_base_url
from .telemetry import (
    IngestionResult,
    ObservationRejection,
    SignalDefinition,
    TelemetryCatalog,
    TelemetryObservation,
    TelemetryType,
    decode_telemetry,
    encode_telemetry,
    format_utc,
)

_APPLICATION_ID = 0x41545344
_SCHEMA_VERSION = 4
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MILLISECOND = timedelta(milliseconds=1)
_SCHEMA = (
    "CREATE TABLE metadata (name TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE signals (
        identity TEXT PRIMARY KEY, data_type TEXT NOT NULL, unit TEXT, definition BLOB NOT NULL,
        confirmed INTEGER NOT NULL DEFAULT 0 CHECK (confirmed IN (0, 1))
    )""",
    """CREATE TABLE batches (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1), id TEXT NOT NULL UNIQUE, payload BLOB NOT NULL
    )""",
    """CREATE TABLE observations (
        seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, payload BLOB NOT NULL,
        payload_bytes INTEGER NOT NULL CHECK (payload_bytes = length(payload)),
        priority INTEGER NOT NULL CHECK (priority BETWEEN 0 AND 2),
        signal_identity TEXT NOT NULL REFERENCES signals(identity),
        batch_id TEXT REFERENCES batches(id), batch_index INTEGER,
        rejection BLOB,
        CHECK ((batch_id IS NULL) = (batch_index IS NULL)),
        CHECK (batch_id IS NULL OR rejection IS NULL)
    )""",
    """CREATE INDEX pending_observations ON observations(priority DESC, seq)
       WHERE batch_id IS NULL AND rejection IS NULL""",
    """CREATE UNIQUE INDEX batch_positions ON observations(batch_id, batch_index)
       WHERE batch_id IS NOT NULL""",
)


class BufferOwnershipError(RuntimeError):
    """Indicate that another buffer instance already owns this directory."""


class BufferIdentityError(ValueError):
    """Indicate that the stored buffer belongs to another installation or agent."""


@dataclass(frozen=True, slots=True)
class BufferStats:
    """Count stored observations and the bytes included in the offline capacity."""

    pending: int
    in_batch: int
    rejected: int
    payload_bytes: int

    @property
    def total(self) -> int:
        """Count every observation that still occupies buffer capacity."""
        return self.pending + self.in_batch + self.rejected


class SignalPriority(IntEnum):
    """Provide stable priority levels used to select the next unsent batch."""

    LOW = 0
    NORMAL = 1
    HIGH = 2


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    """Report the durable identifier or the reason an observation was refused."""

    observation_id: UUID | None = None
    rejection_reason: str | None = None

    @property
    def accepted(self) -> bool:
        """Return true when the observation was committed to SQLite."""
        return self.observation_id is not None


@dataclass(frozen=True, slots=True)
class LocalObservation:
    """Carry a verified producer and its observation before default times are filled in."""

    producer_uid: int
    category: str
    key: str
    value: object
    received_at: datetime
    tag: str | None = None
    observation_id: UUID | None = None
    observed_at: datetime | None = None
    priority: SignalPriority = SignalPriority.NORMAL
    detail: str | None = None
    metadata: dict | None = None


@dataclass(frozen=True, slots=True)
class LocalEnqueueResult:
    """Return the effective observation time and the durable local receipt."""

    observation_id: UUID | None = None
    observed_at: datetime | None = None
    accepted_at: datetime | None = None
    retry_until: datetime | None = None
    rejection_reason: str | None = None

    @property
    def accepted(self) -> bool:
        """Report whether this submission has a committed local observation."""
        return self.observation_id is not None


@dataclass(frozen=True, slots=True)
class LocalTelemetryCounts:
    """Summarize durable enqueue and remote outcomes for one producer and signal."""

    producer_uid: int
    signal: tuple[str, str, str | None]
    enqueued: int
    accepted: int
    rejected: int


@dataclass(frozen=True, slots=True)
class LocalSignal:
    """Expose a stable signal definition and its server confirmation flag."""

    definition: SignalDefinition
    confirmed: bool


@dataclass(frozen=True, slots=True)
class TelemetryBatch:
    """Retain the batch identity, observation order and exact bytes for replay."""

    request_id: UUID
    payload: bytes = field(repr=False)
    observation_ids: tuple[UUID, ...]


@dataclass(frozen=True, slots=True)
class RejectedObservation:
    """Retain the original observation and the diagnostic that led to its archival."""

    observation_id: UUID
    payload: bytes = field(repr=False)
    priority: SignalPriority
    batch_id: UUID
    server_request_id: str | None
    received_at: datetime | None
    error: ObservationRejection


def _signal_identity(definition: SignalDefinition) -> str:
    """Encode category, key and tag without delimiter or null ambiguity."""
    return encode_telemetry([definition.category, definition.key, definition.tag]).decode("utf-8")


def _compatible_signal(db: sqlite3.Connection, identity: str, definition: SignalDefinition) -> bool:
    """Treat absent and empty units alike and refuse changes to type or unit."""
    existing = db.execute(
        "SELECT data_type, unit FROM signals WHERE identity=?", (identity,)
    ).fetchone()
    return existing is None or existing == (definition.data_type.value, definition.unit or None)


def _store_signal(db: sqlite3.Connection, identity: str, definition: SignalDefinition) -> None:
    """Record a new definition without replacing existing metadata or confirmation."""
    db.execute(
        "INSERT INTO signals(identity, data_type, unit, definition) VALUES (?, ?, ?, ?) ON CONFLICT(identity) DO NOTHING",
        (identity, definition.data_type.value, definition.unit or None, definition.payload),
    )


def _read_signal(payload: bytes) -> SignalDefinition:
    """Reconstruct the public definition from its persisted wire representation."""
    value = decode_telemetry(payload)
    return SignalDefinition(
        value["categoria"],
        value["clave"],
        value["tipoDato"],
        tag=value.get("tag"),
        unit=value.get("unidad"),
        human_name=value.get("nombreHumano"),
        description=value.get("descripcion"),
        metadata=value.get("metadatos"),
    )


def _require_regular_batch(payload: dict) -> None:
    """Protect the reserved signal even if an older SDK already persisted it."""
    for row in payload.get("catalogo", {}).get("senales", ()):
        _require_regular_signal(row["categoria"], row["clave"])
    for row in payload["observaciones"]:
        _require_regular_signal(row["categoria"], row["clave"])
        definition = row.get("definicionSenal")
        if definition is not None:
            _require_regular_signal(definition["categoria"], definition["clave"])


class DurableTelemetryBuffer:
    """Open a local buffer explicitly and serialize database work on a dedicated thread."""

    def __init__(
        self,
        directory: str | Path,
        base_url: str,
        agent_guid: UUID | str,
        *,
        max_observations: int = 10_000,
        max_payload_bytes: int = 16 * 1024 * 1024,
        operation_timeout: float = 8.0,
        health_probe_interval: float = 15.0,
        _local_clock: Callable[[], datetime] | None = None,
    ) -> None:
        """Bind one buffer to an agent and set finite local capacity limits."""
        self.directory = Path(directory).expanduser().absolute()
        self.base_url = normalize_base_url(base_url)
        self.agent_guid = UUID(agent_guid) if isinstance(agent_guid, str) else agent_guid
        if not isinstance(self.agent_guid, UUID) or not self.agent_guid.int:
            raise ValueError("The telemetry buffer requires a nonzero agent UUID")
        if (
            type(max_observations) is not int
            or type(max_payload_bytes) is not int
            or min(max_observations, max_payload_bytes) < 1
        ):
            raise ValueError("Telemetry buffer limits must be positive integers")
        self._max_observations = max_observations
        self._max_payload_bytes = max_payload_bytes
        if type(operation_timeout) not in (float, int) or not 0.05 <= operation_timeout <= 120:
            raise ValueError("SQLite operation timeout must be between 0.05 and 120 seconds")
        if type(health_probe_interval) not in (float, int) or not 1 <= health_probe_interval <= 3600:
            raise ValueError("SQLite health probe interval must be between 1 and 3600 seconds")
        self._operation_timeout = operation_timeout
        self._health_probe_interval = health_probe_interval
        self._local_clock = _local_clock or self._utc_now
        self._owner_gate = asyncio.Lock()
        self._pending_operation: asyncio.Task | None = None
        self._storage_fault: StorageFault | None = None
        self._status_listener: Callable[[], None] | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._closing: asyncio.Task[None] | None = None
        self._db: sqlite3.Connection | None = None
        self._lock: int | None = None
        self._ready = False
        self._leased: UUID | None = None
        self._lease_pending = False
        self._settlement: asyncio.Task[None] | None = None

    @property
    def is_open(self) -> bool:
        """Report whether the buffer holds an open, initialized connection."""
        return self._ready

    @property
    def storage_fault(self) -> StorageFault | None:
        """Report the last durability fault or current contention without querying SQLite."""
        return self._storage_fault

    def _notify_storage_state(self) -> None:
        """Wake the control scheduler from the event loop when durability changes."""
        if self._status_listener is not None:
            self._status_listener()

    def _set_storage_fault(self, fault: StorageFault) -> None:
        """Retain the first hard fault until a verified reopen, even after late success."""
        current = self._storage_fault
        if current is None or not current.requires_reopen:
            self._storage_fault = fault
            self._notify_storage_state()

    async def __aenter__(self) -> "DurableTelemetryBuffer":
        """Open the database off the network loop and verify its stored identity."""
        if self._executor is not None or self._closing is not None:
            raise RuntimeError("The telemetry buffer is already open or closing")
        executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="attacus-sqlite")
        self._executor = executor
        try:
            await self._run_bounded(self._open, opening=True)
        except BaseException:
            try:
                await self.close()
            except (OSError, sqlite3.Error, StorageUnavailableError):
                # Report the original open error even if cleanup also fails.
                pass
            raise
        if self._executor is not executor or self._closing is not None:
            raise RuntimeError("The telemetry buffer closed during startup")
        # Opening includes an integrity check and a successful write probe.
        self._ready = True
        self._storage_fault = None
        self._notify_storage_state()
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        """Close the SQLite connection before releasing the directory lock."""
        await self.close()

    async def close(self) -> None:
        """Join one shielded shutdown while outstanding SQL operations finish."""
        executor = self._executor
        if executor is None:
            return
        self._ready = False
        self._notify_storage_state()
        if self._closing is None:
            self._closing = asyncio.create_task(self._shutdown(executor))
            self._closing.add_done_callback(self._consume_completion)
        deadline = asyncio.timeout(self._operation_timeout)
        try:
            async with deadline:
                # A timed-out caller leaves cleanup running with the directory lock still held.
                await asyncio.shield(self._closing)
        except TimeoutError:
            if not deadline.expired():
                raise
            fault = StorageFault("timeout", "close")
            self._set_storage_fault(fault)
            raise StorageUnavailableError(fault) from None

    async def _shutdown(self, executor: ThreadPoolExecutor) -> None:
        """Schedule close after prior work and retire the worker without blocking the loop."""
        try:
            if self._settlement is not None:
                await asyncio.gather(self._settlement, return_exceptions=True)
            if self._pending_operation is not None:
                await asyncio.gather(self._pending_operation, return_exceptions=True)
            # The single worker runs close after any SQLite call that outlived its deadline.
            await asyncio.get_running_loop().run_in_executor(executor, self._close)
        except (OSError, sqlite3.Error) as error:
            self._set_storage_fault(
                classify_storage_error(error, "close") or StorageFault("sqlite_error", "close")
            )
            raise
        finally:
            executor.shutdown(wait=False)
            self._executor = None
            self._closing = None
            self._leased = None
            self._pending_operation = None

    async def _call[T](self, operation: Callable[..., T], *args: object) -> T:
        """Submit one operation to the connection's owning thread."""
        return await self._run_bounded(operation, *args)

    async def _run_bounded[T](
        self, operation: Callable[..., T], *args: object, opening: bool = False
    ) -> T:
        """Keep one timed native operation, even if its awaiting caller is cancelled."""
        executor = self._executor
        async with self._owner_gate:
            # A cancelled waiter can release the gate while its shielded operation is active.
            if self._pending_operation is not None and not self._pending_operation.done():
                await asyncio.shield(asyncio.gather(self._pending_operation, return_exceptions=True))
            # A queued operation belongs to the connection that was open when it arrived.
            if (
                executor is None
                or self._executor is not executor
                or self._closing is not None
                or (not opening and not self._ready)
            ):
                raise RuntimeError("The telemetry buffer is closed")
            if not opening and self._storage_fault is not None and self._storage_fault.requires_reopen:
                raise StorageUnavailableError(self._storage_fault)
            pending = asyncio.create_task(self._execute_timed(executor, operation, args))
            pending.add_done_callback(self._consume_completion)
            self._pending_operation = pending
            return await asyncio.shield(pending)

    async def _execute_timed[T](
        self, executor: ThreadPoolExecutor, operation: Callable[..., T], args: tuple[object, ...]
    ) -> T:
        """Declare a stalled operation unhealthy without attempting to cancel its syscall."""
        name = getattr(operation, "__name__", type(operation).__name__).removeprefix("_")
        future = asyncio.get_running_loop().run_in_executor(executor, operation, *args)
        future.add_done_callback(self._consume_completion)
        deadline = asyncio.timeout(self._operation_timeout)
        probing = operation == self._probe_storage
        try:
            async with deadline:
                # The deadline bounds the wait in the event loop. Native I/O may still complete.
                result = await asyncio.shield(future)
        except Exception as error:
            if isinstance(error, TimeoutError) and deadline.expired():
                fault = StorageFault("timeout", name)
                self._set_storage_fault(fault)
                raise StorageUnavailableError(fault) from None
            fault = classify_storage_error(error, name)
            if fault is None and probing:
                fault = StorageFault("probe_failed", name)
            if fault is not None:
                self._set_storage_fault(fault)
            raise
        if probing and self._storage_fault is not None and not self._storage_fault.requires_reopen:
            self._storage_fault = None
            self._notify_storage_state()
        return result

    @staticmethod
    def _consume_completion(future: asyncio.Future) -> None:
        """Retrieve failures from detached work, including work finishing after a timeout."""
        if not future.cancelled():
            # Retrieve a late exception without replacing the fault reported at the deadline.
            future.exception()

    async def _monitor_storage(self) -> None:
        """Check write durability while idle, without blocking the control scheduler."""
        while True:
            await asyncio.sleep(self._health_probe_interval)
            current = self._storage_fault
            if not self._ready or (current is not None and current.requires_reopen):
                continue
            try:
                await self._call(self._probe_storage)
            except Exception:
                # The owner records probe failures while the buffer is open.
                continue

    def _open(self) -> None:
        """Acquire exclusive ownership, validate the header and initialize the schema."""
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        lock = os.open(
            self.directory / "telemetry.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600
        )
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(lock)
            raise BufferOwnershipError("Another buffer owns this telemetry directory") from None
        except BaseException:
            os.close(lock)
            raise
        self._lock = lock
        try:
            path = self.directory / "telemetry.sqlite3"
            # Link the directory as a unit so SQLite keeps the database and its sidecars together.
            if path.is_symlink():
                raise ValueError("The telemetry database path must not be a symbolic link")
            try:
                descriptor = os.open(
                    path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600
                )
            except FileExistsError:
                pass
            else:
                os.close(descriptor)
            # Give lock contention time to return SQLITE_BUSY before the SDK deadline.
            self._db = sqlite3.connect(
                path, isolation_level=None, timeout=min(5.0, self._operation_timeout * 0.75)
            )
            self._setup_database()
        except BaseException as error:
            try:
                self._close()
            except (OSError, sqlite3.Error):
                # Preserve the original error for the storage watchdog.
                error.add_note("Closing the failed SQLite connection also failed")
            raise

    def _setup_database(self) -> None:
        """Refuse unrelated or damaged files before changing SQLite settings."""
        db = self._connection()
        application = db.execute("PRAGMA application_id").fetchone()[0]
        version = db.execute("PRAGMA user_version").fetchone()[0]
        empty = (
            application == version == 0
            and db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone() is None
        )
        if not empty and (application != _APPLICATION_ID or version not in range(1, _SCHEMA_VERSION + 1)):
            raise ValueError("Unsupported telemetry database format")
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise sqlite3.DatabaseError("Telemetry database integrity check failed")
        expected = {"base_url": self.base_url, "agent_guid": str(self.agent_guid)}
        if not empty and dict(db.execute("SELECT name, value FROM metadata")) != expected:
            raise BufferIdentityError(
                "The telemetry buffer belongs to another installation or agent"
            )
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
            raise sqlite3.DatabaseError("The telemetry buffer requires WAL journal mode")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        if version < _SCHEMA_VERSION:
            # Install missing tables and advance the version in the same transaction.
            with self._transaction() as transaction:
                if empty:
                    for statement in _SCHEMA:
                        transaction.execute(statement)
                    transaction.executemany(
                        "INSERT INTO metadata(name, value) VALUES (?, ?)", expected.items()
                    )
                    transaction.execute(f"PRAGMA application_id={_APPLICATION_ID}")
                if version < 2:
                    transaction.execute(
                        "CREATE TABLE storage_health (value INTEGER NOT NULL CHECK (value IN (0, 1)))"
                    )
                    transaction.execute("INSERT INTO storage_health(value) VALUES (0)")
                if version < 3:
                    transaction.execute(
                        """CREATE TABLE enqueue_receipts (
                            id TEXT PRIMARY KEY NOT NULL,
                            fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32)
                        )"""
                    )
                transaction.execute("ALTER TABLE observations ADD COLUMN producer_uid INTEGER")
                transaction.execute(
                    """CREATE TABLE local_enqueue_receipts (
                        id TEXT PRIMARY KEY NOT NULL,
                        producer_uid INTEGER NOT NULL,
                        fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
                        created_ms INTEGER NOT NULL,
                        observed_at TEXT NOT NULL,
                        accepted_at TEXT NOT NULL,
                        retry_until_ms INTEGER NOT NULL
                    )"""
                )
                transaction.execute(
                    "CREATE INDEX local_retry_expiry ON local_enqueue_receipts(retry_until_ms)"
                )
                transaction.execute(
                    """CREATE TABLE local_retry_state (
                        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                        expired_through_ms INTEGER NOT NULL
                    )"""
                )
                transaction.execute("INSERT INTO local_retry_state VALUES (1, -1)")
                transaction.execute(
                    """CREATE TABLE local_telemetry_counts (
                        producer_uid INTEGER NOT NULL,
                        signal_identity TEXT NOT NULL,
                        enqueued INTEGER NOT NULL,
                        accepted INTEGER NOT NULL,
                        rejected INTEGER NOT NULL,
                        PRIMARY KEY (producer_uid, signal_identity)
                    ) WITHOUT ROWID"""
                )
                transaction.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")
        self._probe_storage()

    def _probe_storage(self) -> None:
        """Force an actual FULL-synchronous WAL commit, not a cached read."""
        with self._transaction() as db:
            # Flipping the marker dirties a page even when there are no observations to send.
            if db.execute("UPDATE storage_health SET value=1-value").rowcount != 1:
                raise sqlite3.DatabaseError("Invalid telemetry storage health marker")

    @staticmethod
    def _utc_now() -> datetime:
        """Supply the default wall clock for timestamps that cross process restarts."""
        return datetime.now(UTC)

    def _close(self) -> None:
        """Close owned resources even when opening the database failed partway."""
        try:
            if self._db is not None:
                self._db.close()
        finally:
            self._db = None
            if self._lock is not None:
                os.close(self._lock)
                self._lock = None

    def _connection(self) -> sqlite3.Connection:
        """Return the connection only to work already running on its owner thread."""
        if self._db is None:
            raise RuntimeError("The telemetry database is closed")
        return self._db

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        """Acquire the SQLite write lock and roll back the whole change on failure."""
        db = self._connection()
        db.execute("BEGIN IMMEDIATE")
        try:
            yield db
            db.commit()
        except BaseException as error:
            # SQLite can already have rolled back the transaction after an I/O or full-disk error.
            if db.in_transaction:
                try:
                    db.rollback()
                except sqlite3.Error:
                    fault = classify_storage_error(error, "transaction")
                    if fault is None or not fault.requires_reopen:
                        raise
                    error.add_note("Rolling back the failed SQLite transaction also failed")
            raise

    async def statistics(self) -> BufferStats:
        """Return a consistent count of stored observations and payload bytes."""
        return await self._call(self._statistics)

    def _statistics(self) -> BufferStats:
        """Count all capacity-bearing rows in one SQLite statement."""
        row = (
            self._connection()
            .execute(
                """SELECT count(*) FILTER (WHERE batch_id IS NULL AND rejection IS NULL),
                      count(*) FILTER (WHERE batch_id IS NOT NULL), count(rejection),
                      coalesce(sum(payload_bytes), 0) FROM observations""",
            )
            .fetchone()
        )
        return BufferStats(*row)

    async def enqueue(
        self,
        observation: TelemetryObservation,
        priority: SignalPriority = SignalPriority.NORMAL,
        *,
        observation_id: UUID | None = None,
    ) -> EnqueueResult:
        """Persist an observation and use an optional caller-supplied UUID for safe retry."""
        if not isinstance(observation, TelemetryObservation):
            raise TypeError("A telemetry observation is required")
        _require_regular_signal(observation.definition.category, observation.definition.key)
        if not isinstance(priority, SignalPriority):
            raise ValueError("Invalid telemetry priority")
        if observation_id is not None and (
            not isinstance(observation_id, UUID) or not observation_id.int
        ):
            raise ValueError("The observation ID must be a nonzero UUID")
        return await self._call(self._enqueue, observation, priority, observation_id)

    def _enqueue(
        self,
        observation: TelemetryObservation,
        priority: SignalPriority,
        observation_id: UUID | None = None,
    ) -> EnqueueResult:
        """Commit the observation, its signal definition and any receipt together."""
        definition = observation.definition
        payload = observation.payload
        fingerprint = None
        if observation_id is not None:
            # Encoded JSON escapes NUL, so the separator cannot appear in either JSON value.
            fingerprint = sha256(bytes((priority,)) + definition.payload + b"\0" + payload).digest()
        with self._transaction() as db:
            if observation_id is not None:
                key = str(observation_id)
                receipt = db.execute(
                    "SELECT fingerprint FROM enqueue_receipts WHERE id=?", (key,)
                ).fetchone()
                if receipt is not None:
                    if receipt[0] == fingerprint:
                        return EnqueueResult(observation_id)
                    return EnqueueResult(rejection_reason="observation_id_conflict")
                if self._identifier_in_use(db, key):
                    return EnqueueResult(rejection_reason="observation_id_conflict")
            observation_id = observation_id if observation_id is not None else uuid4()
            refusal = self._insert_observation(db, observation_id, observation, priority)
            if refusal is not None:
                return EnqueueResult(rejection_reason=refusal)
            if fingerprint is not None:
                # Keep the receipt after settlement removes the observation from the outbox.
                db.execute(
                    "INSERT INTO enqueue_receipts(id, fingerprint) VALUES (?, ?)",
                    (str(observation_id), fingerprint),
                )
            return EnqueueResult(observation_id)

    @staticmethod
    def _identifier_in_use(db: sqlite3.Connection, key: str) -> bool:
        """Keep queued and previously accepted caller-supplied identifiers distinct."""
        row = db.execute(
            """SELECT 1 FROM observations WHERE id=?
               UNION ALL SELECT 1 FROM enqueue_receipts WHERE id=?
               UNION ALL SELECT 1 FROM local_enqueue_receipts WHERE id=?
               LIMIT 1""",
            (key, key, key),
        ).fetchone()
        return row is not None

    def _insert_observation(
        self,
        db: sqlite3.Connection,
        identifier: UUID,
        observation: TelemetryObservation,
        priority: SignalPriority,
        producer_uid: int | None = None,
    ) -> str | None:
        """Apply the shared outbox capacity and definition checks before inserting."""
        definition = observation.definition
        identity = _signal_identity(definition)
        payload = observation.payload
        if not _compatible_signal(db, identity, definition):
            return "signal_definition_conflict"
        stats = self._statistics()
        if (
            stats.total >= self._max_observations
            or stats.payload_bytes + len(payload) > self._max_payload_bytes
        ):
            return "buffer_full"
        _store_signal(db, identity, definition)
        db.execute(
            """INSERT INTO observations(id, payload, payload_bytes, priority, signal_identity, producer_uid)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (str(identifier), payload, len(payload), int(priority), identity, producer_uid),
        )
        if producer_uid is not None:
            self._update_local_counts(db, producer_uid, identity, enqueued=1)
        return None

    @staticmethod
    def _update_local_counts(
        db: sqlite3.Connection, uid: int, identity: str,
        *, enqueued: int = 0, accepted: int = 0, rejected: int = 0,
    ) -> None:
        """Update summaries in the same transaction as their outbox changes."""
        db.execute(
            """INSERT INTO local_telemetry_counts VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(producer_uid, signal_identity) DO UPDATE SET
               enqueued=enqueued+excluded.enqueued, accepted=accepted+excluded.accepted,
               rejected=rejected+excluded.rejected""",
            (uid, identity, enqueued, accepted, rejected),
        )

    async def read_local_counts(
        self,
        *,
        producer_uid: int | None = None,
        signal: tuple[str, str, str | None] | None = None,
        limit: int = 25,
        offset: int = 0,
    ) -> tuple[LocalTelemetryCounts, ...]:
        """Page the local producer and signal counters with optional exact filters."""
        if type(limit) is not int or type(offset) is not int or not 1 <= limit <= 500 or offset < 0:
            raise ValueError("Invalid counter page limit or offset")
        identity = None if signal is None else encode_telemetry(list(signal)).decode("utf-8")
        return await self._call(self._read_local_counts, producer_uid, identity, limit, offset)

    def _read_local_counts(
        self, uid: int | None, identity: str | None, limit: int, offset: int
    ) -> tuple[LocalTelemetryCounts, ...]:
        """Read bounded aggregate records without retaining per-attempt messages."""
        rows = self._connection().execute(
            """SELECT producer_uid, signal_identity, enqueued, accepted, rejected
               FROM local_telemetry_counts
               WHERE (? IS NULL OR producer_uid=?) AND (? IS NULL OR signal_identity=?)
               ORDER BY producer_uid, signal_identity LIMIT ? OFFSET ?""",
            (uid, uid, identity, identity, limit, offset),
        )
        return tuple(
            LocalTelemetryCounts(
                producer, tuple(decode_telemetry(key.encode("utf-8"))), enqueued, accepted, rejected
            )
            for producer, key, enqueued, accepted, rejected in rows
        )

    async def enqueue_local(
        self, submission: LocalObservation, *, retry_window_seconds: int, max_receipts: int = 50_000
    ) -> LocalEnqueueResult:
        """Store a local observation and return the same receipt on an authorized retry."""
        if not isinstance(submission, LocalObservation):
            raise TypeError("A local observation submission is required")
        if type(submission.producer_uid) is not int or not 0 <= submission.producer_uid < (1 << 32) - 1:
            raise ValueError("Invalid local producer UID")
        if not isinstance(submission.priority, SignalPriority):
            raise ValueError("Invalid telemetry priority")
        if type(retry_window_seconds) is not int or not 1 <= retry_window_seconds <= (1 << 31) - 1:
            raise ValueError("Invalid local retry window")
        if type(max_receipts) is not int or not 1 <= max_receipts <= (1 << 31) - 1:
            raise ValueError("Invalid local receipt capacity")
        identifier = submission.observation_id
        if identifier is not None and (
            not isinstance(identifier, UUID) or identifier.version != 7 or identifier.variant != RFC_4122
        ):
            raise ValueError("Local retries require a UUIDv7")
        _require_regular_signal(submission.category, submission.key)
        # Snapshot the evidence with the value, preserving fingerprints of older requests.
        fields = {"value": submission.value}
        if submission.detail is not None:
            fields["detail"] = submission.detail
        if submission.metadata is not None:
            if not isinstance(submission.metadata, dict):
                raise TypeError("Local observation metadata must be a JSON object")
            fields["metadata"] = submission.metadata
        payload = encode_telemetry(fields, sort_keys=True)
        observed = None if submission.observed_at is None else format_utc(submission.observed_at)
        received = format_utc(submission.received_at)
        identity = encode_telemetry([submission.category, submission.key, submission.tag])
        fingerprint = sha256(
            identity + b"\0" + str(int(submission.priority)).encode("ascii") + b"\0"
            + (observed or "").encode("ascii") + b"\0" + payload
        ).digest()
        return await self._call(
            self._enqueue_local, submission.producer_uid, identity.decode("utf-8"),
            payload, observed, received, submission.priority, identifier, fingerprint,
            retry_window_seconds, max_receipts,
        )

    def _enqueue_local(
        self,
        uid: int,
        identity: str,
        payload: bytes,
        observed: str | None,
        received: str,
        priority: SignalPriority,
        identifier: UUID | None,
        fingerprint: bytes,
        window: int,
        max_receipts: int,
    ) -> LocalEnqueueResult:
        """Look up the receipt before assigning times and committing a new observation."""
        with self._transaction() as db:
            accepted = self._local_clock()
            now_ms = (accepted - _EPOCH) // _MILLISECOND
            until_ms = None
            if identifier is not None:
                key = str(identifier)
                row = db.execute(
                    """SELECT producer_uid, fingerprint, observed_at, accepted_at, retry_until_ms
                       FROM local_enqueue_receipts WHERE id=?""",
                    (key,),
                ).fetchone()
                if row is not None:
                    return self._repeat_local_receipt(db, identifier, uid, fingerprint, now_ms, row)
                expired_through = self._prune_local_receipts(db, now_ms)
                created_ms = identifier.int >> 80
                until_ms = created_ms + window * 1000
                if created_ms > now_ms + 30_000:
                    return LocalEnqueueResult(rejection_reason="invalid_observation_id")
                if until_ms <= now_ms or created_ms <= expired_through:
                    return LocalEnqueueResult(rejection_reason="retry_expired")
                if self._identifier_in_use(db, key):
                    return LocalEnqueueResult(rejection_reason="observation_id_conflict")
                if db.execute("SELECT count(*) FROM local_enqueue_receipts").fetchone()[0] >= max_receipts:
                    return LocalEnqueueResult(rejection_reason="receipt_full")
            stored = self._get_signal(identity)
            if stored is None:
                return LocalEnqueueResult(rejection_reason="signal_unknown")
            observed_at = datetime.fromisoformat(observed or received)
            fields = decode_telemetry(payload)
            value = fields["value"]
            if stored.definition.data_type is TelemetryType.UTC_MOMENT and isinstance(value, str):
                value = datetime.fromisoformat(value)
            observation = TelemetryObservation(
                stored.definition, value, observed_at, detail=fields.get("detail"),
                metadata=fields.get("metadata"), include_definition=not stored.confirmed,
            )
            actual_id = identifier if identifier is not None else uuid4()
            refusal = self._insert_observation(db, actual_id, observation, priority, uid)
            if refusal is not None:
                return LocalEnqueueResult(rejection_reason=refusal)
            retry_until = None
            if until_ms is not None:
                # The outbox row and its local receipt become visible in the same commit.
                db.execute(
                    "INSERT INTO local_enqueue_receipts VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        str(actual_id), uid, fingerprint, created_ms, format_utc(observed_at),
                        format_utc(accepted), until_ms,
                    ),
                )
                retry_until = _EPOCH + until_ms * _MILLISECOND
            return LocalEnqueueResult(actual_id, observed_at, accepted, retry_until)

    def _repeat_local_receipt(
        self, db: sqlite3.Connection, identifier: UUID,
        uid: int, fingerprint: bytes, now_ms: int, row: tuple,
    ) -> LocalEnqueueResult:
        """Return a valid receipt only to the producer that originally committed it."""
        owner, original, observed, accepted, until = row
        if owner != uid:
            return LocalEnqueueResult(rejection_reason="observation_id_conflict")
        if until <= now_ms:
            # Persist the cutoff before reporting expiry so a clock rollback cannot revive the ID.
            self._prune_local_receipts(db, now_ms)
            return LocalEnqueueResult(rejection_reason="retry_expired")
        if original != fingerprint:
            return LocalEnqueueResult(rejection_reason="observation_id_conflict")
        return LocalEnqueueResult(
            identifier, datetime.fromisoformat(observed), datetime.fromisoformat(accepted),
            _EPOCH + until * _MILLISECOND,
        )

    async def prune_local_receipts(self) -> None:
        """Retire expired local receipts while leaving queued observations intact."""
        await self._call(self._prune_receipts)

    def _prune_receipts(self) -> None:
        """Commit housekeeping even when producers are idle."""
        with self._transaction() as db:
            self._prune_local_receipts(db, (self._local_clock() - _EPOCH) // _MILLISECOND)

    @staticmethod
    def _prune_local_receipts(db: sqlite3.Connection, now_ms: int) -> int:
        """Advance the durable UUID cutoff in the same transaction as receipt deletion."""
        latest = db.execute(
            "SELECT max(created_ms) FROM local_enqueue_receipts WHERE retry_until_ms<=?", (now_ms,)
        ).fetchone()[0]
        if latest is not None:
            db.execute(
                "UPDATE local_retry_state SET expired_through_ms=max(expired_through_ms, ?)", (latest,)
            )
            db.execute("DELETE FROM local_enqueue_receipts WHERE retry_until_ms<=?", (now_ms,))
        return db.execute("SELECT expired_through_ms FROM local_retry_state").fetchone()[0]

    async def read_signals(self, *, limit: int = 100, offset: int = 0) -> tuple[LocalSignal, ...]:
        """Read stable catalog definitions with deterministic pagination."""
        if type(limit) is not int or type(offset) is not int or not 1 <= limit <= 500 or offset < 0:
            raise ValueError("Invalid signal page limit or offset")
        return await self._call(self._read_signals, limit, offset)

    async def register_signal(self, definition: SignalDefinition) -> bool:
        """Register a durable signal definition and report whether its type and unit agree."""
        if not isinstance(definition, SignalDefinition):
            raise TypeError("A signal definition is required")
        _require_regular_signal(definition.category, definition.key)
        return await self._call(self._register_signal, definition)

    def _register_signal(self, definition: SignalDefinition) -> bool:
        """Validate and register the definition in one SQLite transaction."""
        key = _signal_identity(definition)
        with self._transaction() as db:
            if not _compatible_signal(db, key, definition):
                return False
            _store_signal(db, key, definition)
            return True

    async def get_signal(
        self, category: str, key: str, tag: str | None = None
    ) -> LocalSignal | None:
        """Look up one registered signal by its full identity."""
        _require_regular_signal(category, key)
        identity = encode_telemetry([category, key, tag]).decode("utf-8")
        return await self._call(self._get_signal, identity)

    def _get_signal(self, identity: str) -> LocalSignal | None:
        """Read the persisted definition and confirmation flag on the SQLite owner."""
        row = self._connection().execute(
            "SELECT definition, confirmed FROM signals WHERE identity=?", (identity,)
        ).fetchone()
        return None if row is None else LocalSignal(_read_signal(row[0]), bool(row[1]))

    def _read_signals(self, limit: int, offset: int) -> tuple[LocalSignal, ...]:
        """Fetch the selected definitions from the connection-owning thread."""
        rows = self._connection().execute(
            "SELECT definition, confirmed FROM signals ORDER BY identity LIMIT ? OFFSET ?",
            (limit, offset),
        )
        return tuple(
            LocalSignal(_read_signal(definition), bool(confirmed)) for definition, confirmed in rows
        )

    async def lease_batch(
        self,
        *,
        limit: int = 500,
        configuration_revision: str | None = None,
        policy_revision: str | None = None,
        catalog: TelemetryCatalog | None = None,
    ) -> TelemetryBatch | None:
        """Lease the stored batch or durably prepare one from eligible observations."""
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError("The telemetry batch limit must be between 1 and 500")
        metadata = {}
        for key, revision in (
            ("revisionConfiguracionConocida", configuration_revision),
            ("revisionPoliticaConocida", policy_revision),
        ):
            if revision is not None:
                if not isinstance(revision, str) or len(revision) > 120:
                    raise ValueError("Invalid telemetry batch revision")
                metadata[key] = revision
        if catalog is not None and not isinstance(catalog, TelemetryCatalog):
            raise TypeError("A telemetry catalog is required")
        if self._leased is not None or self._lease_pending:
            return None
        executor = self._executor
        self._lease_pending = True
        try:
            batch = await self._call(self._prepare_batch, limit, metadata, catalog)
            if self._executor is not executor or not self._ready:
                raise RuntimeError("The telemetry buffer closed while preparing a batch")
            self._leased = batch.request_id if batch is not None else None
            return batch
        finally:
            self._lease_pending = False

    def release_batch(self, request_id: UUID) -> None:
        """Release the in-memory lease without modifying the durable batch."""
        if self._leased is None or self._leased != request_id:
            raise ValueError("The requested telemetry batch is not leased")
        if self._settlement is not None:
            raise RuntimeError("The telemetry batch is being settled")
        self._leased = None

    async def complete_batch(self, result: IngestionResult) -> None:
        """Commit a validated result without exposing partial updates on cancellation."""
        if self._leased != result.batch_id or self._settlement is not None:
            raise ValueError("The telemetry result does not match an available lease")
        self._settlement = asyncio.create_task(self._settle(result))
        # Cancellation of the caller leaves settlement running against the current lease.
        await asyncio.shield(self._settlement)

    async def _settle(self, result: IngestionResult) -> None:
        """Retire the lease only after SQLite finishes committing the result."""
        try:
            await self._call(self._commit_result, result)
            self._leased = None
        finally:
            self._settlement = None

    def _commit_result(self, result: IngestionResult) -> None:
        """Delete accepts, archive rejects and confirm accepted signals in one transaction."""
        request_id = str(result.batch_id)
        errors = {item.index: item for item in result.errors}
        with self._transaction() as db:
            rows = db.execute(
                """SELECT id, batch_index, signal_identity, producer_uid
                   FROM observations WHERE batch_id=? ORDER BY batch_index""",
                (request_id,),
            ).fetchall()
            if (
                not rows
                or result.accepted + result.rejected != len(rows)
                or type(result.accepted) is not int
                or type(result.rejected) is not int
                or min(result.accepted, result.rejected) < 0
                or len(errors) != len(result.errors)
                or len(errors) != result.rejected
                or any(index < 0 or index >= len(rows) for index in errors)
                or any(index != position for position, (_, index, _, _) in enumerate(rows))
            ):
                raise ValueError("The ingestion result cannot settle the stored batch")
            # The response identifies rejected rows by their original position in the batch.
            for identifier, index, identity, producer in rows:
                error = errors.get(index)
                if error is None:
                    db.execute("UPDATE signals SET confirmed=1 WHERE identity=?", (identity,))
                    db.execute("DELETE FROM observations WHERE id=?", (identifier,))
                else:
                    self._archive(db, identifier, result, error)
                if producer is not None:
                    self._update_local_counts(
                        db, producer, identity, accepted=int(error is None), rejected=int(error is not None)
                    )
            db.execute("DELETE FROM batches WHERE id=?", (request_id,))

    @staticmethod
    def _archive(
        db: sqlite3.Connection,
        identifier: str,
        result: IngestionResult,
        error: ObservationRejection,
    ) -> None:
        """Preserve the original observation along with its rejection diagnostics."""
        diagnostic = {
            "telemetriaRequestId": str(result.batch_id),
            "requestId": result.request_id,
            "recibidoEnUtc": format_utc(result.received_at)
            if result.received_at is not None
            else None,
            "indice": error.index,
            "code": error.code,
            "message": error.message,
            "campo": error.field,
        }
        db.execute(
            "UPDATE observations SET rejection=?, batch_id=NULL, batch_index=NULL WHERE id=?",
            (encode_telemetry(diagnostic), identifier),
        )

    async def read_rejected(
        self, *, limit: int = 100, offset: int = 0
    ) -> tuple[RejectedObservation, ...]:
        """Read preserved rejections in original enqueue order without removing them."""
        if type(limit) is not int or type(offset) is not int or not 1 <= limit <= 500 or offset < 0:
            raise ValueError("Invalid rejection page limit or offset")
        return await self._call(self._read_rejected, limit, offset)

    def _read_rejected(self, limit: int, offset: int) -> tuple[RejectedObservation, ...]:
        """Read archived payloads together with their recorded diagnostic fields."""
        rows = self._connection().execute(
            """SELECT id, payload, priority, rejection FROM observations WHERE rejection IS NOT NULL
               ORDER BY seq LIMIT ? OFFSET ?""",
            (limit, offset),
        )
        results = []
        for identifier, payload, priority, diagnostic in rows:
            data = decode_telemetry(diagnostic)
            results.append(
                RejectedObservation(
                    UUID(identifier),
                    payload,
                    SignalPriority(priority),
                    UUID(data["telemetriaRequestId"]),
                    data["requestId"],
                    read_time(data, "recibidoEnUtc") if data["recibidoEnUtc"] is not None else None,
                    ObservationRejection(
                        data["indice"], data["code"], data["message"], data["campo"]
                    ),
                )
            )
        return tuple(results)

    async def remove_rejected(self, observation_id: UUID) -> bool:
        """Explicitly remove one rejected observation and free its capacity."""
        if not isinstance(observation_id, UUID):
            raise TypeError("An observation UUID is required")
        return await self._call(self._remove_rejected, observation_id)

    def _remove_rejected(self, observation_id: UUID) -> bool:
        """Delete only an archived row, leaving pending or leased data untouched."""
        return (
            self._connection()
            .execute(
                "DELETE FROM observations WHERE id=? AND rejection IS NOT NULL",
                (str(observation_id),),
            )
            .rowcount
            == 1
        )

    def _prepare_batch(
        self, limit: int, metadata: dict, catalog: TelemetryCatalog | None
    ) -> TelemetryBatch | None:
        """Persist a new batch and its positions atomically, or return existing bytes unchanged."""
        with self._transaction() as db:
            existing = db.execute("SELECT id, payload FROM batches WHERE singleton=1").fetchone()
            if existing is not None:
                # Replay with the original bytes even if configuration or catalog settings changed.
                request_id, payload = existing
                _require_regular_batch(decode_telemetry(payload))
                rows = db.execute(
                    "SELECT id, batch_index FROM observations WHERE batch_id=? ORDER BY batch_index",
                    (request_id,),
                ).fetchall()
                if not 1 <= len(rows) <= 500 or any(
                    index != expected for expected, (_, index) in enumerate(rows)
                ):
                    raise sqlite3.DatabaseError("Stored telemetry batch has inconsistent positions")
                return TelemetryBatch(
                    UUID(request_id), payload, tuple(UUID(identifier) for identifier, _ in rows)
                )
            rows = db.execute(
                """SELECT id, payload FROM observations WHERE batch_id IS NULL AND rejection IS NULL
                   ORDER BY priority DESC, seq LIMIT ?""",
                (limit,),
            ).fetchall()
            if not rows:
                return None
            body = dict(metadata)
            if catalog is not None:
                for signal in catalog.signals:
                    identity = _signal_identity(signal)
                    if not _compatible_signal(db, identity, signal):
                        raise ValueError(
                            "The telemetry catalog conflicts with a local signal definition"
                        )
                    _store_signal(db, identity, signal)
                body["catalogo"] = decode_telemetry(catalog.payload)
            request_id = new_request_id()
            body.update(
                telemetriaRequestId=str(request_id),
                emitidoEnUtc=format_utc(datetime.now(UTC)),
                observaciones=[decode_telemetry(item) for _, item in rows],
            )
            _require_regular_batch(body)
            payload = encode_telemetry(body)
            db.execute(
                "INSERT INTO batches(singleton, id, payload) VALUES (1, ?, ?)",
                (str(request_id), payload),
            )
            db.executemany(
                "UPDATE observations SET batch_id=?, batch_index=? WHERE id=?",
                (
                    (str(request_id), index, identifier)
                    for index, (identifier, _) in enumerate(rows)
                ),
            )
            return TelemetryBatch(
                request_id, payload, tuple(UUID(identifier) for identifier, _ in rows)
            )
