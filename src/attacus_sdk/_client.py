"""Own the control protocol and the associated agent session."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import partial
from math import inf, isfinite
from time import monotonic
from urllib.parse import urlencode
from uuid import UUID

from ._control import (
    AgentState,
    Configuration,
    Coordination,
    HeartbeatReceipt,
    SessionGrant,
    SessionState,
    parse_agent_state,
    parse_configuration,
    parse_heartbeat,
    parse_session_grant,
)
from ._delivery import TelemetryDelivery
from ._health_delivery import HealthDelivery
from ._identity import identity_for
from ._ids import new_request_id
from ._ownership import AgentOwnership
from ._protocol import ApiError, ProtocolError, decode_response, encode_json
from ._retry import authorization_refused, is_transient, needs_login, retry_delay
from ._storage_fault import StorageFault, StorageUnavailableError
from ._transport import HttpTransport
from .buffer import DurableTelemetryBuffer, EnqueueResult, SignalPriority, TelemetryBatch
from .ddns import (
    DdnsConcession,
    DdnsIntention,
    DdnsIntentionResult,
    DdnsPage,
    parse_ddns_intention_result,
    parse_ddns_page,
)
from .health import ServiceHealth
from .options import AgentOptions
from .telemetry import IngestionResult, TelemetryCatalog, TelemetryObservation, parse_ingestion


@dataclass(frozen=True, slots=True)
class _Operation:
    """Freeze the identity and body of a replayable token operation."""

    request_id: str
    body: bytes = field(repr=False)
    started_at: float


@dataclass(slots=True)
class _Work:
    """Keep a queued operation and its future until it succeeds or is cancelled."""

    operation: Callable[[float], Awaitable[object]]
    result: asyncio.Future
    due: float
    backoff: float = 1.0


class AgentClient:
    """Represent one provisioned agent and its active control session."""

    def __init__(
        self,
        options: AgentOptions,
        *,
        telemetry_buffer: DurableTelemetryBuffer | None = None,
        telemetry_batch_size: int = 100,
        telemetry_interval: float = 1.0,
        telemetry_catalog: TelemetryCatalog | None = None,
        service_health: ServiceHealth | None = None,
        status_agent_interval: float = 30.0,
        _clock: Callable[[], float] = monotonic,
    ) -> None:
        """Prepare process identity and transport without making a network request."""
        self._options = options
        self._clock = _clock
        self._identity = identity_for(options.base_url, options.agent_guid)
        self._transport = HttpTransport(
            options.base_url, family_probe_timeout=options.family_probe_timeout
        )
        self._grant: SessionGrant | None = None
        self._last_session_id: str | None = None
        self._expires_at = 0.0
        self._refresh_at = inf
        self._heartbeat_at = inf
        self._heartbeat_interval = 1.0
        self._configuration_at = inf
        self._refresh_retry_at = 0.0
        self._refresh_backoff = 1.0
        self._configuration_backoff = 1.0
        self._heartbeat_backoff = 1.0
        self._refresh_operation: _Operation | None = None
        self._work: list[_Work] = []
        self._wake = asyncio.Event()
        if service_health is not None and not isinstance(service_health, ServiceHealth):
            raise TypeError("A ServiceHealth reporter is required")
        self._service_health = service_health if service_health is not None else ServiceHealth()
        self._health_delivery = HealthDelivery(status_agent_interval, _clock)
        self._heartbeat_healthy = False
        self._delivery = None
        self._telemetry_turn = True
        if telemetry_buffer is not None:
            if (telemetry_buffer.base_url, telemetry_buffer.agent_guid) != (
                options.base_url,
                options.agent_guid,
            ):
                raise ValueError("The telemetry buffer must belong to the client identity")
            if type(telemetry_batch_size) is not int or not 1 <= telemetry_batch_size <= 500:
                raise ValueError("Invalid telemetry batch size")
            if (
                type(telemetry_interval) not in (int, float)
                or not isfinite(telemetry_interval)
                or not 0.1 <= telemetry_interval <= 2_147_483.647
            ):
                raise ValueError("Invalid telemetry interval")
            if telemetry_catalog is not None and not isinstance(
                telemetry_catalog, TelemetryCatalog
            ):
                raise TypeError("A telemetry catalog is required")
            self._delivery = TelemetryDelivery(
                telemetry_buffer,
                telemetry_batch_size,
                telemetry_interval,
                telemetry_catalog,
                _clock,
                self._wake,
            )
        self._worker: asyncio.Task[None] | None = None
        self._closing: asyncio.Task[None] | None = None
        self._startup_complete = False
        self._authentication_failure: ApiError | None = None
        self._resume: asyncio.Future[None] | None = None
        self._configuration: Configuration | None = None
        self._last_heartbeat: HeartbeatReceipt | None = None

    @property
    def configuration(self) -> Configuration | None:
        """Expose the most recent fully validated configuration."""
        return self._configuration

    @property
    def last_heartbeat(self) -> HeartbeatReceipt | None:
        """Expose the last heartbeat actually acknowledged by the server."""
        return self._last_heartbeat

    @property
    def authentication_failure(self) -> ApiError | None:
        """Return the rejection that suspended the client, if any."""
        return self._authentication_failure

    @property
    def telemetry_failure(self) -> Exception | None:
        """Expose a delivery-only fault while the control channel continues to run."""
        return self._delivery.failure if self._delivery is not None else None

    @property
    def storage_fault(self) -> StorageFault | None:
        """Expose the buffer's current storage diagnosis without consulting SQLite."""
        return self._delivery.buffer.storage_fault if self._delivery is not None else None

    @property
    def status_agent(self) -> bool:
        """Read effective health without exposing the service's reporting handle."""
        return self._service_health._remaining() > 0 and self._sdk_is_healthy()

    @property
    def status_agent_delivery_failure(self) -> Exception | None:
        """Read the latest fault delivering a status sample, independently of SQLite."""
        return self._health_delivery.failure

    def _sdk_is_healthy(self) -> bool:
        """Require an active session, current control success and usable configured storage."""
        return (
            self._startup_complete
            and self._closing is None
            and self._grant is not None
            and self._clock() < self._expires_at
            and self._heartbeat_healthy
            and self._configuration is not None
            and self._configuration_backoff == 1.0
            and self._refresh_backoff == 1.0
            and (
                self._delivery is None
                or (
                    self._delivery.buffer.is_open
                    and self.storage_fault is None
                    and self._delivery.failure is None
                )
            )
        )

    @property
    def last_ingestion(self) -> IngestionResult | None:
        """Expose the last ingestion result after its database transaction committed."""
        return self._delivery.last_result if self._delivery is not None else None

    async def record_telemetry(
        self,
        observation: TelemetryObservation,
        priority: SignalPriority = SignalPriority.NORMAL,
        *,
        observation_id: UUID | None = None,
    ) -> EnqueueResult:
        """Store an observation, optionally keyed for retry, and wake the delivery worker."""
        if self._delivery is None:
            raise RuntimeError("The client has no telemetry buffer")
        result = await self._delivery.buffer.enqueue(
            observation, priority, observation_id=observation_id
        )
        if result.accepted:
            self._delivery.notify_enqueue()
        return result

    def retry_telemetry_delivery(self) -> None:
        """Resume an explicitly paused telemetry consumer without altering pending data."""
        if self._delivery is None or not self._startup_complete or self._closing is not None:
            raise RuntimeError("The telemetry consumer is not running")
        fault = self.storage_fault
        if fault is not None and fault.requires_reopen:
            raise StorageUnavailableError(fault)
        self._delivery.retry()

    def retry_authentication(self, agent_secret: str | None = None) -> None:
        """Resume a suspended session, optionally with a corrected secret."""
        if self._resume is None or self._resume.done():
            raise RuntimeError("Authentication is not suspended")
        if agent_secret is not None:
            self._options = replace(self._options, agent_secret=agent_secret)
        self._authentication_failure = None
        self._resume.set_result(None)

    @classmethod
    async def probe_connection(cls, options: AgentOptions) -> Configuration:
        """Validate login and configuration without starting the control or telemetry loops."""
        client = cls(options)
        try:
            async with client._transport:
                await client._login(retry=False)
                return await client._fetch_configuration()
        finally:
            client._clear_session()
            client._last_session_id = None

    async def start(self) -> None:
        """Open transport, log in, fetch current policy and send the first heartbeat."""
        if self._worker is not None or self._closing is not None:
            raise RuntimeError("The agent is already started or closing")
        ready = asyncio.get_running_loop().create_future()
        worker = asyncio.create_task(self._serve(ready))
        self._worker = worker
        try:
            await asyncio.wait((ready, worker), return_when=asyncio.FIRST_COMPLETED)
            if not ready.done():
                worker.result()
                raise asyncio.CancelledError("The agent closed before startup completed")
        except BaseException:
            await self._stop_worker(worker)
            raise
        finally:
            if not ready.done():
                ready.cancel()

    async def _serve(self, ready: asyncio.Future[None]) -> None:
        """Own the file lock and transport from startup through shutdown."""
        self._configuration = None
        self._last_heartbeat = None
        self._heartbeat_healthy = False
        self._heartbeat_backoff = 1.0
        self._configuration_backoff = 1.0
        buffer = self._delivery.buffer if self._delivery is not None else None
        monitor = None
        try:
            with AgentOwnership(self._options.base_url, self._options.agent_guid):
                loop = asyncio.get_running_loop()
                # The service may report from another thread. Wake the scheduler on its own loop.
                self._service_health._bind(partial(loop.call_soon_threadsafe, self._wake.set))
                try:
                    if buffer is not None:
                        buffer._status_listener = self._wake.set
                        monitor = asyncio.create_task(buffer._monitor_storage())
                    async with self._transport:
                        try:
                            await self._connect()
                        except ApiError as error:
                            if not authorization_refused(error):
                                raise
                            self._suspend_authentication(error)
                        self._startup_complete = True
                        ready.set_result(None)
                        await self._run()
                finally:
                    self._service_health._unbind()
                    if monitor is not None:
                        buffer._status_listener = None
                        monitor.cancel()
                        await asyncio.gather(monitor, return_exceptions=True)
                    if self._delivery is not None:
                        await self._delivery.close()
        except asyncio.CancelledError:
            pass
        finally:
            self._clear_session()

    async def close(self) -> None:
        """Close the transport and erase the live credential from the client."""
        worker = self._worker
        if worker is not None:
            await self._stop_worker(worker)

    async def _stop_worker(self, worker: asyncio.Task[None]) -> None:
        """Share one shutdown operation among concurrent callers for this worker."""
        if self._worker is not worker:
            return
        if self._closing is None:
            self._closing = asyncio.create_task(self._terminate(worker))
        await asyncio.shield(self._closing)

    async def _terminate(self, worker: asyncio.Task[None]) -> None:
        """Join the cancelled worker before allowing a new start."""
        try:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        finally:
            self._worker = None
            self._closing = None

    def _clear_session(self) -> None:
        """Discard live session data and settle all queued promises after shutdown."""
        self._startup_complete = False
        self._heartbeat_healthy = False
        self._health_delivery.reset()
        self._grant = None
        self._expires_at = 0.0
        self._refresh_at = self._heartbeat_at = self._configuration_at = inf
        self._authentication_failure = None
        self._resume = None
        self._finish_pending()

    async def wait(self) -> None:
        """Wait for the control worker and expose any failure to the caller."""
        if self._worker is None:
            raise RuntimeError("The agent is not running")
        await asyncio.shield(self._worker)

    async def get_state(self) -> AgentState:
        """Read server state without updating session expiry or sending a heartbeat."""
        return await self._submit(self._get_state)

    async def get_ddns_page(self, *, limit: int = 100, cursor: str | None = None) -> DdnsPage:
        """Read one page without interpreting or rewriting the server's cursor."""
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError("The DDNS page limit must be between 1 and 500")
        if cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError("A DDNS cursor must be a nonempty string")
        query = {"limit": str(limit)}
        if cursor is not None:
            query["cursor"] = cursor
        route = "ddns?" + urlencode(query)

        async def request_page(deadline: float) -> DdnsPage:
            """Read and validate the selected page within the scheduler's time budget."""
            value, _ = await self._request_authenticated("GET", route, deadline=deadline)
            return parse_ddns_page(value)

        return await self._submit(request_page)

    async def get_ddns_concessions(self, *, limit: int = 100) -> tuple[DdnsConcession, ...]:
        """Traverse all pages and stop if the server repeats a cursor."""
        cursor = None
        seen = set()
        concessions = []
        while True:
            page = await self.get_ddns_page(limit=limit, cursor=cursor)
            concessions.extend(page.concessions)
            cursor = page.next_cursor
            if cursor is None:
                return tuple(concessions)
            if cursor in seen:
                raise ProtocolError("The server repeated a DDNS cursor")
            seen.add(cursor)

    async def send_ddns_intention(self, intention: DdnsIntention) -> DdnsIntentionResult:
        """Submit one immutable intention and replay its bytes after transient failure."""
        if not isinstance(intention, DdnsIntention):
            raise TypeError("A DDNS intention is required")
        route = f"ddns/{intention.concession_id}/intenciones"
        body = encode_json(intention._body())

        async def send_intention(deadline: float) -> DdnsIntentionResult:
            """Send once using the live token and retain the original intention on retry."""
            value, _ = await self._request_authenticated(
                "POST", route, body, deadline=deadline, statuses=(200, 202)
            )
            return parse_ddns_intention_result(value)

        return await self._submit(send_intention)

    async def _get_state(self, deadline: float) -> AgentState:
        """Request and validate the state within the scheduler's available time."""
        response, session_id = await self._request_authenticated("GET", "me", deadline=deadline)
        return parse_agent_state(response, self._options.agent_guid, session_id)

    async def _connect(self) -> None:
        """Establish a new live session or retry a server-directed restart."""
        while True:
            try:
                self._heartbeat_healthy = False
                await self._login()
                await self._initial_configuration()
                await self._run_heartbeat()
                self._health_delivery.reset()
                return
            except ApiError as error:
                if not needs_login(error) and error.action != "login_again":
                    raise
                self._grant = None
                await asyncio.sleep(retry_delay(1.0, error))

    def _suspend_authentication(self, error: ApiError) -> None:
        """Stop authenticated work until the application explicitly resumes it."""
        self._grant = None
        self._authentication_failure = error
        self._finish_pending(error)
        self._resume = asyncio.get_running_loop().create_future()

    def _make_login(self, request_id: str) -> bytes:
        """Build a single unauthenticated login payload and retain its exact bytes."""
        payload = {
            "guid": str(self._options.agent_guid),
            "secreto": self._options.agent_secret,
            "loginRequestId": request_id,
            "bootId": self._identity.boot_id,
            "hostname": self._options.hostname,
            "versionAgente": self._options.agent_version,
            "timestampClienteUtc": self._timestamp(),
        }
        if self._last_session_id is not None:
            payload["sessionIdAnterior"] = self._last_session_id
        return encode_json(payload)

    async def _login(self, *, retry: bool = True) -> SessionGrant:
        """Open a session and commit the response only after validating its correlation."""
        request_id = str(new_request_id())
        # A lost response leaves the outcome uncertain. Retry with the original ID and bytes.
        body = self._make_login(request_id)
        started_at = self._clock()
        backoff = 1.0
        while True:
            try:
                response = await self._transport.request(
                    "POST", "login", timeout=self._options.request_timeout, body=body
                )
                result = parse_session_grant(
                    decode_response(response),
                    expected_id=request_id,
                    expected_agent=self._options.agent_guid,
                )
            except Exception as error:
                if not retry or not is_transient(error):
                    raise
                await asyncio.sleep(retry_delay(backoff, error))
                backoff = min(30.0, backoff * 2)
            else:
                self._accept_grant(result, started_at)
                self._configuration_at = inf
                return result

    def _accept_grant(self, grant: SessionGrant, started_at: float) -> None:
        """Set expiry and renewal deadlines from the time a token operation began."""
        ttl = grant.session.expires_in_seconds
        margin = grant.session.renew_before_seconds
        self._grant = grant
        self._last_session_id = grant.session.id
        # Start the local lifetime before the round trip so response latency consumes the budget.
        self._expires_at = started_at + ttl
        self._refresh_at = started_at + max(0.1, min(ttl / 2 - 1, ttl - margin))
        self._refresh_retry_at = 0.0
        self._refresh_backoff = 1.0
        self._refresh_operation = None

    def _observe_live_session(self, session: SessionState, started_at: float) -> None:
        """Use later session metadata only to bring the renewal deadline forward."""
        reported_due = started_at + max(
            0.1, session.expires_in_seconds - session.renew_before_seconds
        )
        self._refresh_at = min(self._refresh_at, reported_due)

    async def _refresh(self, deadline: float = inf) -> None:
        """Rotate the token only if the response matches both the request and the old session."""
        operation = self._refresh_operation
        if operation is None:
            request_id = str(new_request_id())
            payload = self._request_context()
            payload["refreshRequestId"] = request_id
            payload["sessionIdActual"] = self._last_session_id
            operation = _Operation(request_id, encode_json(payload), self._clock())
            self._refresh_operation = operation
        # Retain the same refresh operation across transient failures until a grant is validated.
        response, previous = await self._request_authenticated(
            "POST", "session/refresh", operation.body, deadline=deadline
        )
        grant = parse_session_grant(
            response,
            expected_id=operation.request_id,
            expected_agent=self._options.agent_guid,
            previous_session=previous,
        )
        self._accept_grant(grant, operation.started_at)
        self._coordinate(grant.coordination)

    async def _initial_configuration(self) -> None:
        """Retry startup configuration only while the current token remains usable."""
        backoff = 1.0
        while True:
            try:
                await self._fetch_configuration()
                return
            except Exception as error:
                if not is_transient(error):
                    raise
                await asyncio.sleep(
                    min(max(0.0, self._expires_at - self._clock()), retry_delay(backoff, error))
                )
                backoff = min(30.0, backoff * 2)

    async def _fetch_configuration(self, deadline: float = inf) -> Configuration:
        """Read and apply configuration only if the full response is valid."""
        started_at = self._clock()
        response, session_id = await self._request_authenticated(
            "GET", "configuracion", deadline=deadline
        )
        context, configuration = parse_configuration(response, self._options.agent_guid, session_id)
        self._observe_live_session(context.session, started_at)
        recommended = max(1, configuration.life_policy.heartbeat_interval_seconds / 2 - 1)
        self._heartbeat_interval = min(recommended, self._options.heartbeat_interval or recommended)
        self._configuration = configuration
        self._configuration_at = inf
        self._configuration_backoff = 1.0
        self._heartbeat_at = min(self._heartbeat_at, self._clock() + self._heartbeat_interval)
        return configuration

    async def _heartbeat(self, deadline: float = inf) -> HeartbeatReceipt:
        """Send a new sequence and publish only its matching receipt."""
        started_at = self._clock()
        sequence = self._identity.next_sequence()
        payload = self._request_context()
        payload["seq"] = sequence
        payload["uptimeSeconds"] = max(0, int(started_at - self._identity.started_at))
        response, session_id = await self._request_authenticated(
            "POST", "heartbeat", encode_json(payload), deadline=deadline
        )
        receipt = parse_heartbeat(response, self._options.agent_guid, session_id, sequence)
        self._observe_live_session(receipt.context.session, started_at)
        self._last_heartbeat = receipt
        self._heartbeat_healthy = True
        self._heartbeat_at = self._clock() + self._heartbeat_interval
        self._heartbeat_backoff = 1.0
        self._coordinate(receipt.coordination)
        return receipt

    async def _request_authenticated(
        self,
        method: str,
        route: str,
        body: bytes | None = None,
        *,
        deadline: float = inf,
        statuses: tuple[int, ...] = (200,),
        require_ok: bool = True,
    ) -> tuple[dict, str]:
        """Send with the current token only while its monotonic deadline permits it."""
        login = self._grant
        now = self._clock()
        remaining = self._expires_at - now
        if login is None or remaining <= 0:
            raise ApiError(403, "session_expired_locally", "login_required", None)
        if deadline <= now:
            raise TimeoutError("The control deadline has already elapsed")
        response = await self._transport.request(
            method,
            route,
            timeout=min(self._options.request_timeout, remaining, deadline - now),
            body=body,
            headers={"Authorization": f"Bearer {login.token}"},
        )
        return decode_response(response, *statuses, require_ok=require_ok), login.session.id

    async def _send_telemetry(self, batch: TelemetryBatch, deadline: float) -> IngestionResult:
        """Send the frozen batch with the current Bearer and validate its acknowledgement."""
        value, _ = await self._request_authenticated(
            "POST", "telemetria", batch.payload, deadline=deadline, require_ok=False
        )
        return parse_ingestion(value, batch.request_id, len(batch.observation_ids))

    async def _run(self) -> None:
        """Run due control operations serially, sleeping until the next deadline."""
        try:
            while True:
                if self._resume is not None:
                    await self._resume
                    self._resume = None
                try:
                    if self._grant is None:
                        await self._connect()
                    await self._run_next()
                except ApiError as error:
                    if needs_login(error):
                        self._grant = None
                        self._refresh_operation = None
                        await asyncio.sleep(retry_delay(1.0, error))
                    elif authorization_refused(error):
                        self._suspend_authentication(error)
                    else:
                        raise
        finally:
            self._finish_pending()

    async def _run_next(self) -> None:
        """Schedule one due operation, giving control deadlines priority over application work."""
        now = self._clock()
        if now >= self._expires_at:
            raise ApiError(403, "session_expired_locally", "login_required", None)
        refresh_due = max(self._refresh_at, self._refresh_retry_at)
        if now >= self._heartbeat_at:
            await self._run_heartbeat(max(now + 0.01, refresh_due))
            return
        if now >= refresh_due:
            try:
                await self._refresh(self._heartbeat_at)
            except Exception as error:
                if not is_transient(error):
                    raise
                self._refresh_retry_at = self._clock() + retry_delay(self._refresh_backoff, error)
                self._refresh_backoff = min(30.0, self._refresh_backoff * 2)
            return
        deadline = min(self._heartbeat_at, refresh_due, self._expires_at)
        if now >= self._configuration_at:
            try:
                await self._fetch_configuration(deadline)
            except Exception as error:
                if not is_transient(error):
                    raise
                self._configuration_at = self._clock() + retry_delay(
                    self._configuration_backoff, error
                )
                self._configuration_backoff = min(30.0, self._configuration_backoff * 2)
            return
        self._work = [work for work in self._work if not work.result.done()]
        work = next((item for item in self._work if item.due <= now), None)
        telemetry_due = self._delivery.next_due() if self._delivery is not None else inf
        application_deadline = min(deadline, self._configuration_at)
        report_remaining = self._service_health._remaining()
        healthy = report_remaining > 0 and self._sdk_is_healthy()
        health_due = self._health_delivery.next_due(healthy, report_remaining)
        if health_due <= now:
            # Send health before durable telemetry and without waiting for an SQLite task.
            self._coordinate(
                await self._health_delivery.send_due(
                    healthy,
                    report_remaining,
                    application_deadline,
                    self._send_telemetry,
                )
            )
            return
        if telemetry_due <= now and (work is None or self._telemetry_turn):
            self._telemetry_turn = False
            self._coordinate(
                await self._delivery.step(
                    self._configuration, application_deadline, self._send_telemetry
                )
            )
            return
        if work is not None:
            self._telemetry_turn = True
            await self._run_work(work, application_deadline)
            return
        next_work = min((work.due for work in self._work), default=inf)
        # Wake at report expiry even if no new service report or network operation is due.
        expiry = now + report_remaining if healthy else inf
        await self._wait_until(
            min(application_deadline, next_work, telemetry_due, health_due, expiry)
        )

    async def _run_heartbeat(self, deadline: float = inf) -> None:
        """Defer a failed heartbeat so renewal can proceed, then use a new sequence."""
        try:
            await self._heartbeat(deadline)
        except Exception as error:
            self._heartbeat_healthy = False
            if (
                isinstance(error, ApiError)
                and error.status == 409
                and error.code == "heartbeat_seq_antiguo"
                and error.action == "continue"
            ):
                self._heartbeat_at = self._clock() + self._heartbeat_interval
                return
            if not is_transient(error):
                raise
            self._heartbeat_at = self._clock() + retry_delay(self._heartbeat_backoff, error)
            self._heartbeat_backoff = min(30.0, self._heartbeat_backoff * 2)

    def _coordinate(self, coordination: Coordination | None) -> None:
        """Schedule pending updates without resetting an existing backoff."""
        if coordination is None:
            return
        if coordination.action == "login_required":
            raise ApiError(403, "session_rejected_by_coordination", "login_required", None)
        now = self._clock()
        if (
            coordination.requires_configuration
            or coordination.requires_policy
            or coordination.action == "refresh_config"
        ):
            if self._configuration_at == inf:
                self._configuration_at = now
        if coordination.requires_session_refresh or coordination.action == "refresh_session":
            self._refresh_at = min(self._refresh_at, now)

    async def _submit[T](self, operation: Callable[[float], Awaitable[T]]) -> T:
        """Queue an application operation with a bounded number of pending callers."""
        if (
            self._worker is None
            or self._worker.done()
            or not self._startup_complete
            or self._closing is not None
        ):
            raise RuntimeError("The agent is not running")
        if self._authentication_failure is not None:
            raise self._authentication_failure
        self._work = [work for work in self._work if not work.result.done()]
        if len(self._work) >= 64:
            raise RuntimeError("The application operation queue is full")
        future = asyncio.get_running_loop().create_future()
        self._work.append(_Work(operation, future, self._clock()))
        self._wake.set()
        return await future

    async def _run_work(self, work: _Work, deadline: float) -> None:
        """Execute one eligible caller request and stop network work on cancellation."""
        task = asyncio.ensure_future(work.operation(deadline))
        try:
            await asyncio.wait((task, work.result), return_when=asyncio.FIRST_COMPLETED)
            if work.result.done():
                return
            try:
                value = task.result()
            except Exception as error:
                if isinstance(error, ApiError) and (
                    needs_login(error) or authorization_refused(error)
                ):
                    raise
                if is_transient(error):
                    work.due = self._clock() + retry_delay(work.backoff, error)
                    work.backoff = min(30.0, work.backoff * 2)
                else:
                    work.result.set_exception(error)
            else:
                work.result.set_result(value)
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def _finish_pending(self, error: Exception | None = None) -> None:
        """Fail or cancel pending application operations when processing stops."""
        for work in self._work:
            if not work.result.done():
                if error is None:
                    work.result.cancel()
                else:
                    work.result.set_exception(error)
        self._work.clear()

    async def _wait_until(self, deadline: float) -> None:
        """Wake when a deadline arrives or another task schedules work."""
        delay = max(0.0, deadline - self._clock())
        try:
            async with asyncio.timeout(delay):
                await self._wake.wait()
        except TimeoutError:
            pass
        finally:
            self._wake.clear()

    def _request_context(self) -> dict:
        """Build the process and revision fields shared by control requests."""
        configuration = self._configuration
        return {
            "bootId": self._identity.boot_id,
            "timestampClienteUtc": self._timestamp(),
            "revisionConfiguracionConocida": configuration.revision
            if configuration is not None
            else None,
            "revisionPoliticaConocida": configuration.policy_revision
            if configuration is not None
            else None,
        }

    @staticmethod
    def _timestamp() -> str:
        """Return an RFC 3339 timestamp for informational request fields."""
        return datetime.now(UTC).isoformat().replace("+00:00", "Z")
