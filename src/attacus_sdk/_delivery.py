"""Drain one durable telemetry batch at a time without blocking control on SQLite."""

import asyncio
from collections.abc import Awaitable, Callable
from math import inf

from ._control import Configuration, Coordination
from ._protocol import ApiError
from ._retry import authorization_refused, is_transient, needs_login, retry_delay
from ._storage_fault import classify_storage_error
from .buffer import DurableTelemetryBuffer, TelemetryBatch
from .telemetry import IngestionResult, ObservationRejection, TelemetryCatalog


class TelemetryDelivery:
    """Manage one consumer lease and independent preparation and settlement tasks."""

    def __init__(
        self,
        buffer: DurableTelemetryBuffer,
        batch_size: int,
        interval: float,
        catalog: TelemetryCatalog | None,
        clock: Callable[[], float],
        wake: asyncio.Event,
    ) -> None:
        """Retain delivery settings and share the control worker's clock and wake signal."""
        self.buffer = buffer
        self.failure: Exception | None = None
        self.last_result: IngestionResult | None = None
        self._batch_size = batch_size
        self._interval = interval
        self._catalog = catalog
        self._clock = clock
        self._wake = wake
        self._due = -inf
        self._backoff = 1.0
        self._empty = False
        self._batch: TelemetryBatch | None = None
        self._preparing: asyncio.Task[TelemetryBatch | None] | None = None
        self._settling: asyncio.Task[None] | None = None
        self._result: IngestionResult | None = None

    def next_due(self) -> float:
        """Recognize finished database tasks without waiting on unfinished ones."""
        if self.failure is not None:
            return inf
        # Collect finished tasks before pausing so their result or failure reaches the scheduler.
        pending = self._preparing or self._settling
        if pending is not None:
            return -inf if pending.done() else inf
        fault = self.buffer.storage_fault
        if not self.buffer.is_open or (fault is not None and fault.requires_reopen):
            return inf
        return self._due

    def notify_enqueue(self) -> None:
        """Wake an idle consumer without shortening delivery backoff."""
        if self._empty:
            self._due = -inf
        self._wake.set()

    def retry(self) -> None:
        """Resume an explicitly paused consumer without changing an existing batch."""
        if self.failure is None:
            raise RuntimeError("Telemetry delivery is not paused")
        self.failure = None
        self._due = -inf
        self._backoff = 1.0
        self._wake.set()

    async def step(
        self,
        configuration: Configuration | None,
        deadline: float,
        send: Callable[[TelemetryBatch, float], Awaitable[IngestionResult]],
    ) -> Coordination | None:
        """Advance preparation, one network attempt, or durable settlement."""
        try:
            if self._settling is not None:
                return self._finish_settlement()
            if self._preparing is not None:
                self._finish_preparation()
                return None
            if self._batch is None:
                self._start_preparation(configuration)
                return None
            try:
                self._result = await send(self._batch, deadline)
            except Exception as error:
                if (
                    isinstance(error, ApiError)
                    and error.status in {400, 422}
                    and not needs_login(error)
                ):
                    self._result = self._rejected_batch(self._batch, error)
                elif is_transient(error):
                    self._due = self._clock() + retry_delay(self._backoff, error)
                    self._backoff = min(30.0, self._backoff * 2)
                    return None
                else:
                    raise
            # Persist the acknowledgement in a separate task so control can keep sending heartbeats.
            self._settling = asyncio.create_task(self.buffer.complete_batch(self._result))
            self._settling.add_done_callback(self._on_database_done)
        except Exception as error:
            if isinstance(error, ApiError) and (needs_login(error) or authorization_refused(error)):
                raise
            fault = classify_storage_error(error, "delivery")
            if fault is not None and not fault.requires_reopen:
                self._due = self._clock() + self._interval
            else:
                self.failure = error
        return None

    @staticmethod
    def _rejected_batch(batch: TelemetryBatch, error: ApiError) -> IngestionResult:
        """Archive a permanently rejected batch without inventing any server timestamps."""
        code = (error.code or f"http_{error.status}")[:80]
        message = f"Sentinelia rejected the batch with HTTP {error.status}"
        errors = tuple(
            ObservationRejection(index, code, message, None)
            for index in range(len(batch.observation_ids))
        )
        return IngestionResult(batch.request_id, None, None, None, 0, len(errors), errors, None)

    def _start_preparation(self, configuration: Configuration | None) -> None:
        """Start off-loop batch preparation and let the control worker continue."""
        self._empty = False
        self._preparing = asyncio.create_task(
            self.buffer.lease_batch(
                limit=self._batch_size,
                catalog=self._catalog,
                configuration_revision=configuration.revision
                if configuration is not None
                else None,
                policy_revision=configuration.policy_revision
                if configuration is not None
                else None,
            )
        )
        self._preparing.add_done_callback(self._on_database_done)

    def _finish_preparation(self) -> None:
        """Claim the prepared lease or postpone the next attempt if the queue is empty."""
        task, self._preparing = self._preparing, None
        self._batch = task.result()
        self._empty = self._batch is None
        self._due = self._clock() + self._interval if self._empty else -inf

    def _finish_settlement(self) -> Coordination | None:
        """Publish the result and coordination only after the durable commit succeeds."""
        task, self._settling = self._settling, None
        task.result()
        self._batch = None
        self.last_result, self._result = self._result, None
        self._due = self._clock() + self._interval
        self._backoff = 1.0
        return self.last_result.coordination

    def _on_database_done(self, task: asyncio.Task) -> None:
        """Wake control when SQLite has produced a result worth checking."""
        self._wake.set()

    async def close(self) -> None:
        """Join pending database work and release any remaining lease for replay."""
        if self._preparing is not None:
            await asyncio.gather(self._preparing, return_exceptions=True)
            try:
                self._finish_preparation()
            except Exception:
                pass
        if self._settling is not None:
            await asyncio.gather(self._settling, return_exceptions=True)
            try:
                self._finish_settlement()
            except Exception:
                pass
        if self._batch is not None:
            try:
                self.buffer.release_batch(self._batch.request_id)
            except ValueError:
                pass
        self._batch = None
        self._result = None
        self.failure = None
        self._empty = False
        self._due = -inf
        self._backoff = 1.0
