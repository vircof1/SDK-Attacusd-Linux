"""Verify durable telemetry storage using temporary SQLite databases."""

import asyncio
import sqlite3
import sys
import threading
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID, uuid4

from attacus_sdk import IngestionResult, ObservationRejection, StorageUnavailableError
from attacus_sdk.buffer import (
    BufferIdentityError,
    BufferOwnershipError,
    BufferStats,
    DurableTelemetryBuffer,
    LocalObservation,
    SignalPriority,
)
from attacus_sdk.telemetry import (
    SignalDefinition,
    TelemetryCatalog,
    TelemetryObservation,
    TelemetryType,
)


class BufferTests(unittest.IsolatedAsyncioTestCase):
    """Exercise real SQLite ownership and identity checks without network access."""

    async def asyncSetUp(self):
        """Allocate a fresh buffer location and identity per test."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.agent = uuid4()
        self.url = "https://example.test/install/"

    async def test_database_is_opened_off_loop_and_reopens_with_same_identity(self):
        """Confirm that opening, queries and reopening use the owned database thread."""
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            self.assertNotEqual(await buffer._call(threading.get_ident), threading.get_ident())
            self.assertEqual(await buffer.statistics(), BufferStats(0, 0, 0, 0))
        async with DurableTelemetryBuffer(
            self.directory, self.url.removesuffix("/"), self.agent
        ) as buffer:
            self.assertEqual(await buffer.statistics(), BufferStats(0, 0, 0, 0))
        with closing(sqlite3.connect(self.directory / "telemetry.sqlite3")) as connection:
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "wal")

    async def test_rejects_another_owner_or_a_different_agent(self):
        """Reject simultaneous owners or an incompatible identity without altering the file."""
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent):
            with self.assertRaises(BufferOwnershipError):
                async with DurableTelemetryBuffer(self.directory, self.url, self.agent):
                    self.fail("A second owner opened the buffer")
        path = self.directory / "telemetry.sqlite3"
        backup = path.read_bytes()
        with self.assertRaises(BufferIdentityError):
            async with DurableTelemetryBuffer(self.directory, self.url, uuid4()):
                self.fail("Another agent opened the buffer")
        self.assertEqual(path.read_bytes(), backup)

    async def test_refuses_unrelated_sqlite_file_without_migration(self):
        """Keep unrelated data intact when its file name matches the buffer path."""
        path = self.directory / "telemetry.sqlite3"
        with closing(sqlite3.connect(path)) as connection, connection:
            connection.execute("CREATE TABLE unrelated (value INTEGER)")
            connection.execute("INSERT INTO unrelated VALUES (7)")
        before = path.read_bytes()
        with self.assertRaises(ValueError):
            async with DurableTelemetryBuffer(self.directory, self.url, self.agent):
                self.fail("An unrelated database opened as a telemetry buffer")
        self.assertEqual(path.read_bytes(), before)

    async def test_registers_a_signal_before_its_first_observation(self):
        """Persist a definition independently and reject a changed type or reserved name."""
        buffer = DurableTelemetryBuffer(self.directory, self.url, self.agent)
        definition = SignalDefinition("backup", "duration", TelemetryType.DURATION, tag="daily", unit="s")
        async with buffer:
            self.assertTrue(await buffer.register_signal(definition))
            self.assertTrue(await buffer.register_signal(definition))
            self.assertFalse(
                await buffer.register_signal(
                    SignalDefinition("backup", "duration", TelemetryType.TEXT, tag="daily")
                )
            )
            with self.assertRaises(PermissionError):
                await buffer.register_signal(SignalDefinition("agent", "statusAgent", TelemetryType.BOOLEAN))
            self.assertEqual((await buffer.statistics()).total, 0)
        async with buffer:
            self.assertIsNone(await buffer.get_signal("backup", "duration"))
            stored = await buffer.get_signal("backup", "duration", "daily")
            self.assertEqual(stored.definition, definition)
            self.assertFalse(stored.confirmed)
            observation = TelemetryObservation(
                stored.definition, 1, datetime.now(UTC), include_definition=not stored.confirmed
            )
            await buffer.enqueue(observation)
            self.assertIn(b'"definicionSenal"', (await buffer.lease_batch()).payload)

    def observation(self, name="sample", kind=TelemetryType.TEXT, value="𐀀", **options):
        """Create a small observation with a fixed historical timestamp."""
        return TelemetryObservation(
            SignalDefinition("test", name, kind, **options),
            value,
            datetime(2026, 1, 1, tzinfo=UTC),
        )

    async def test_schema_upgrade_preserves_the_prepared_batch(self):
        """Upgrade versions 1 through 3 without changing prepared request identity or bytes."""
        for version in (1, 2, 3):
            with self.subTest(version=version):
                directory = self.directory / str(version)
                buffer = DurableTelemetryBuffer(directory, self.url, self.agent)
                async with buffer:
                    queued = await buffer.enqueue(self.observation())
                    batch = await buffer.lease_batch()
                    self.assertEqual(batch.observation_ids, (queued.observation_id,))
                database = directory / "telemetry.sqlite3"
                with closing(sqlite3.connect(database)) as connection:
                    connection.execute("DROP TABLE local_enqueue_receipts")
                    connection.execute("DROP TABLE local_retry_state")
                    connection.execute("DROP TABLE local_telemetry_counts")
                    connection.execute("ALTER TABLE observations DROP COLUMN producer_uid")
                    if version < 3:
                        connection.execute("DROP TABLE enqueue_receipts")
                    if version == 1:
                        connection.execute("DROP TABLE storage_health")
                    connection.execute(f"PRAGMA user_version={version}")
                async with buffer:
                    self.assertEqual(await buffer.lease_batch(), batch)
                with closing(sqlite3.connect(database)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone(), (4,))

    async def test_migration_from_version_three_can_resume_after_rollback(self):
        """Roll back schema changes together and preserve legacy receipts on retry."""
        database = self.directory / "telemetry.sqlite3"
        buffer = DurableTelemetryBuffer(self.directory, self.url, self.agent)
        sample = self.observation()
        identifier = uuid4()
        async with buffer:
            self.assertTrue((await buffer.enqueue(sample, observation_id=identifier)).accepted)
            batch = await buffer.lease_batch()
        with closing(sqlite3.connect(database)) as db:
            db.execute("DROP TABLE local_enqueue_receipts")
            db.execute("DROP TABLE local_telemetry_counts")
            db.execute("ALTER TABLE observations DROP COLUMN producer_uid")
            # An existing table makes the migration fail after its earlier DDL has executed.
            db.execute("PRAGMA user_version=3")
        with self.assertRaises(sqlite3.OperationalError):
            await buffer.__aenter__()
        with closing(sqlite3.connect(database)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (3,))
            self.assertNotIn("producer_uid", {row[1] for row in db.execute("PRAGMA table_info(observations)")})
            db.execute("DROP TABLE local_retry_state")
        async with buffer:
            self.assertEqual((await buffer.enqueue(sample, observation_id=identifier)).observation_id, identifier)
            self.assertEqual(await buffer.lease_batch(), batch)

    async def test_local_receipt_recovers_generated_time_and_binds_producer(self):
        """Persist a producer receipt with the original generated times and canonical data."""
        now = datetime.now(UTC)
        timestamp = int(now.timestamp() * 1000)
        identifier = UUID(int=(timestamp << 80) | (7 << 76) | (2 << 62) | 42)
        current = [now]
        buffer = DurableTelemetryBuffer(
            self.directory, self.url, self.agent, _local_clock=lambda: current[0]
        )
        request = LocalObservation(
            1001, "tests", "object", {"a": 1, "b": 2}, now, observation_id=identifier
        )
        async with buffer:
            await buffer.register_signal(SignalDefinition("tests", "object", TelemetryType.JSON))
            original = await buffer.enqueue_local(request, retry_window_seconds=60)
            self.assertEqual(original.observation_id, identifier)
            self.assertEqual(original.observed_at, now)
            self.assertEqual(original.accepted_at, now)
        current[0] += timedelta(seconds=4)
        async with buffer:
            repeated = await buffer.enqueue_local(
                replace(request, value={"b": 2, "a": 1}, received_at=current[0]),
                retry_window_seconds=120,
            )
            self.assertEqual(repeated, original)
            other = await buffer.enqueue_local(
                replace(request, producer_uid=1002), retry_window_seconds=60
            )
            self.assertEqual(other.rejection_reason, "observation_id_conflict")
            self.assertEqual((await buffer.statistics()).total, 1)
            self.assertEqual((await buffer.lease_batch()).observation_ids, (identifier,))

    async def test_local_receipt_capacity_and_expiry_do_not_requeue_or_evict(self):
        """Retain live receipts and make expiry irreversible across a reopen and clock rollback."""
        initial = datetime(2026, 11, 19, tzinfo=UTC)
        current = [initial]
        timestamp = int(initial.timestamp() * 1000)
        first_id = UUID(int=(timestamp << 80) | (7 << 76) | (2 << 62) | 42)
        next_id = UUID(int=((timestamp + 1) << 80) | (7 << 76) | (2 << 62) | 43)
        buffer = DurableTelemetryBuffer(
            self.directory, self.url, self.agent, _local_clock=lambda: current[0]
        )
        entry = LocalObservation(1001, "tests", "value", 1, initial, observation_id=first_id)
        async with buffer:
            await buffer.register_signal(SignalDefinition("tests", "value", TelemetryType.NUMBER))
            original = await buffer.enqueue_local(entry, retry_window_seconds=10, max_receipts=1)
            full = await buffer.enqueue_local(
                replace(entry, observation_id=next_id), retry_window_seconds=60, max_receipts=1
            )
            self.assertEqual(full.rejection_reason, "receipt_full")
            self.assertEqual(await buffer.enqueue_local(entry, retry_window_seconds=60), original)
            current[0] = initial + timedelta(seconds=10)
            expired = await buffer.enqueue_local(entry, retry_window_seconds=60)
            self.assertEqual(expired.rejection_reason, "retry_expired")
        current[0] = initial + timedelta(seconds=2)
        async with buffer:
            expired = await buffer.enqueue_local(entry, retry_window_seconds=120)
            self.assertEqual(expired.rejection_reason, "retry_expired")
            second = await buffer.enqueue_local(
                replace(entry, observation_id=next_id), retry_window_seconds=120, max_receipts=1
            )
            self.assertTrue(second.accepted)
            self.assertEqual((await buffer.statistics()).total, 2)

    async def test_local_counts_follow_partial_settlement_once(self):
        """Attribute both outcomes in one batch and keep retries out of the counters."""
        now = datetime.now(UTC)
        prefix = (int(now.timestamp() * 1000) << 80) | (7 << 76) | (2 << 62)
        first = LocalObservation(
            1001, "tests", "value", 1, now, observation_id=UUID(int=prefix | 42)
        )
        second = replace(first, producer_uid=1002, value=2, observation_id=UUID(int=prefix | 43))
        buffer = DurableTelemetryBuffer(self.directory, self.url, self.agent)
        async with buffer:
            await buffer.register_signal(SignalDefinition("tests", "value", TelemetryType.NUMBER))
            receipt = await buffer.enqueue_local(first, retry_window_seconds=60)
            await buffer.enqueue_local(second, retry_window_seconds=60)
            batch = await buffer.lease_batch()
            result = IngestionResult(
                batch.request_id, "test", now, now, 1, 1,
                (ObservationRejection(1, "invalid", "Synthetic rejection", None),), None,
            )
            await buffer.complete_batch(result)
            with self.assertRaises(ValueError):
                await buffer.complete_batch(result)
        async with buffer:
            self.assertEqual(await buffer.enqueue_local(first, retry_window_seconds=60), receipt)
            rows = await buffer.read_local_counts(signal=("tests", "value", None))
            self.assertEqual(
                [(row.producer_uid, row.enqueued, row.accepted, row.rejected) for row in rows],
                [(1001, 1, 1, 0), (1002, 1, 0, 1)],
            )

    async def test_cancelled_enqueue_can_be_retried_without_a_duplicate(self):
        """Cancel the first waiter while SQLite owns the work and retry with the same ID."""
        buffer = DurableTelemetryBuffer(self.directory, self.url, self.agent, max_observations=1)
        observation = self.observation()
        identifier = uuid4()
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        enqueue = buffer._enqueue

        def finish_after_cancellation(*args):
            """Wait until the caller has seen cancellation before starting the transaction."""
            loop.call_soon_threadsafe(started.set)
            if not release.wait(5):
                raise TimeoutError("The test did not release the SQLite worker")
            return enqueue(*args)

        async with buffer:
            with patch.object(buffer, "_enqueue", side_effect=finish_after_cancellation):
                first = asyncio.create_task(buffer.enqueue(observation, observation_id=identifier))
                try:
                    await asyncio.wait_for(started.wait(), 2)
                    first.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await first
                finally:
                    release.set()
            retries = await asyncio.gather(
                buffer.enqueue(observation, observation_id=identifier),
                buffer.enqueue(observation, observation_id=identifier),
            )
            self.assertEqual([result.observation_id for result in retries], [identifier, identifier])
            self.assertEqual((await buffer.statistics()).total, 1)
            self.assertEqual((await buffer.lease_batch()).observation_ids, (identifier,))

    async def test_enqueue_identifier_rejects_changed_data_or_priority(self):
        """Keep a prior receipt bound to its original payload, definition and priority."""
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            observation = self.observation()
            identifier = uuid4()
            original = await buffer.enqueue(observation, observation_id=identifier)
            self.assertEqual(original.observation_id, identifier)
            for value, priority in (
                (self.observation(value="new value"), SignalPriority.NORMAL),
                (self.observation(human_name="Changed"), SignalPriority.NORMAL),
                (observation, SignalPriority.HIGH),
            ):
                result = await buffer.enqueue(value, priority, observation_id=identifier)
                self.assertEqual(result.rejection_reason, "observation_id_conflict")
            await buffer.enqueue(observation)
            await buffer.enqueue(observation)
            self.assertEqual((await buffer.statistics()).total, 3)

    async def test_enqueue_receipt_survives_a_timeout_after_commit(self):
        """Reconcile an enqueue that committed before its caller got a result."""
        buffer = DurableTelemetryBuffer(self.directory, self.url, self.agent, operation_timeout=0.3)
        observation = self.observation()
        identifier = uuid4()
        committed = threading.Event()
        release = threading.Event()
        enqueue = buffer._enqueue

        def delay_result(*args):
            """Commit to SQLite and hold the worker until after the deadline."""
            result = enqueue(*args)
            committed.set()
            if not release.wait(5):
                raise TimeoutError("The test did not release the SQLite worker")
            return result

        async with buffer:
            with patch.object(buffer, "_enqueue", side_effect=delay_result):
                try:
                    with self.assertRaises(StorageUnavailableError):
                        await buffer.enqueue(observation, observation_id=identifier)
                    self.assertTrue(committed.is_set())
                finally:
                    release.set()
        async with buffer:
            retried = await buffer.enqueue(observation, observation_id=identifier)
            self.assertEqual(retried.observation_id, identifier)
            self.assertEqual((await buffer.statistics()).total, 1)

    async def test_sqlite_full_is_latched_and_preserves_the_prepared_batch(self):
        """Exhaust SQLite's page limit without exhausting the host filesystem."""
        buffer = DurableTelemetryBuffer(self.directory, self.url, self.agent)

        def cap_pages():
            """Disallow allocation beyond the database's existing pages."""
            db = buffer._connection()
            (pages,) = db.execute("PRAGMA page_count").fetchone()
            self.assertEqual(db.execute(f"PRAGMA max_page_count={pages}").fetchone(), (pages,))

        async with buffer:
            await buffer.enqueue(self.observation())
            batch = await buffer.lease_batch()
            await buffer._call(cap_pages)
            with self.assertRaises(sqlite3.OperationalError) as raised:
                await buffer.enqueue(self.observation("large", value="𐀀" * 2048))
            self.assertEqual(raised.exception.sqlite_errorcode, sqlite3.SQLITE_FULL)
            self.assertEqual(buffer.storage_fault.kind, "full")
            self.assertEqual(buffer.storage_fault.sqlite_name, "SQLITE_FULL")
            with self.assertRaises(StorageUnavailableError):
                await buffer.statistics()
            self.assertTrue(buffer.storage_fault.requires_reopen)
        async with buffer:
            self.assertIsNone(buffer.storage_fault)
            self.assertEqual(await buffer.lease_batch(), batch)

    async def test_saturation_preserves_existing_observations_and_catalog(self):
        """Reject a high-priority arrival without evicting or registering it."""
        async with DurableTelemetryBuffer(
            self.directory, self.url, self.agent, max_observations=1
        ) as buffer:
            first = self.observation()
            self.assertTrue((await buffer.enqueue(first, SignalPriority.LOW)).accepted)
            second = await buffer.enqueue(self.observation("other"), SignalPriority.HIGH)
            self.assertEqual(second.rejection_reason, "buffer_full")
            self.assertEqual((await buffer.statistics()).payload_bytes, len(first.payload))
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            self.assertEqual((await buffer.statistics()).pending, 1)
            self.assertEqual(
                [item.definition.key for item in await buffer.read_signals()], ["sample"]
            )

    async def test_capacity_counts_utf8_and_rolls_back_new_signals(self):
        """Apply the byte limit to UTF-8 rather than to Unicode code points."""
        first = self.observation()
        max_bytes = len(first.payload.decode("utf-8"))
        async with DurableTelemetryBuffer(
            self.directory, self.url, self.agent, max_payload_bytes=max_bytes
        ) as buffer:
            self.assertEqual((await buffer.enqueue(first)).rejection_reason, "buffer_full")
            self.assertEqual(await buffer.read_signals(), ())
            self.assertEqual((await buffer.statistics()).total, 0)

    async def test_signal_type_and_unit_govern_existing_identity(self):
        """Keep the first type and unit and reject incompatible observations atomically."""
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            self.assertTrue(
                (
                    await buffer.enqueue(
                        self.observation(kind=TelemetryType.NUMBER, value=1, unit="W")
                    )
                ).accepted
            )
            for sample in (
                self.observation(),
                self.observation(kind=TelemetryType.NUMBER, value=1, unit="kW"),
            ):
                result = await buffer.enqueue(sample)
                self.assertEqual(result.rejection_reason, "signal_definition_conflict")
            (signal,) = await buffer.read_signals()
            self.assertEqual(signal.definition.unit, "W")
            self.assertFalse(signal.confirmed)
            self.assertEqual((await buffer.statistics()).pending, 1)

    async def test_batch_order_lease_and_restart_preserve_bytes_and_id(self):
        """Prefer high priority, preserve FIFO and recover the frozen payload verbatim."""
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            low = await buffer.enqueue(self.observation("low"), SignalPriority.LOW)
            first = await buffer.enqueue(self.observation("first"), SignalPriority.HIGH)
            second = await buffer.enqueue(self.observation("second"), SignalPriority.HIGH)
            batch = await buffer.lease_batch(limit=2, configuration_revision="before-restart")
            self.assertEqual(batch.request_id.version, 7)
            self.assertEqual(batch.observation_ids, (first.observation_id, second.observation_id))
            self.assertNotIn(low.observation_id, batch.observation_ids)
            self.assertIsNone(await buffer.lease_batch())
            self.assertEqual((await buffer.statistics()).in_batch, 2)
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            replay = await buffer.lease_batch(limit=1, configuration_revision="after-restart")
            self.assertEqual(replay, batch)
            self.assertIn(b"before-restart", replay.payload)
            buffer.release_batch(replay.request_id)

    async def kill_inside_transaction(self, mode):
        """Kill only the spawned process after receipt of the SQLite trigger marker."""
        script = Path(__file__).with_name("storage_child.py")
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            str(script),
            str(self.directory),
            self.url,
            str(self.agent),
            mode,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            marker = await asyncio.wait_for(child.stdout.readline(), 6)
            self.assertEqual(marker, b"transaction open\n")
        finally:
            if child.returncode is None:
                child.kill()
            await child.wait()

    async def test_crash_during_batch_preparation_rolls_back_positions(self):
        """Kill a process between reservation and commit and reopen its database."""
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            original = await buffer.enqueue(self.observation())
        await self.kill_inside_transaction("prepare")
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            stats = await buffer.statistics()
            self.assertEqual((stats.pending, stats.in_batch), (1, 0))
            batch = await buffer.lease_batch()
            self.assertEqual(batch.observation_ids, (original.observation_id,))

    async def test_crash_during_confirmation_keeps_the_exact_unconfirmed_batch(self):
        """Interrupt a real deletion and confirmation before commit, then replay."""
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            await buffer.enqueue(self.observation())
            original = await buffer.lease_batch()
        await self.kill_inside_transaction("confirm")
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            self.assertEqual((await buffer.statistics()).in_batch, 1)
            self.assertFalse((await buffer.read_signals())[0].confirmed)
            self.assertEqual(await buffer.lease_batch(), original)

    async def test_application_telemetry_cannot_claim_the_health_identity(self):
        """Reject generic samples and catalogs that claim the reserved canonical identity."""
        definition = SignalDefinition(" Agent ", "STATUSagent", TelemetryType.BOOLEAN, tag="other")
        observation = TelemetryObservation(definition, True, datetime(2026, 1, 1, tzinfo=UTC))
        with self.assertRaises(PermissionError):
            TelemetryCatalog((definition,))
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            with self.assertRaises(PermissionError):
                await buffer.enqueue(observation)
            self.assertEqual((await buffer.statistics()).total, 0)

    async def test_legacy_health_batch_is_preserved_without_replaying_it(self):
        """Do not let a batch prepared by an older SDK write the reserved signal."""
        definition = SignalDefinition("agent", "statusAgent", TelemetryType.BOOLEAN)
        observation = TelemetryObservation(definition, True, datetime(2026, 1, 1, tzinfo=UTC))
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            await buffer._call(buffer._enqueue, observation, SignalPriority.NORMAL)
            with self.assertRaises(PermissionError):
                await buffer.lease_batch()
            with patch("attacus_sdk.buffer._require_regular_batch"):
                batch = await buffer.lease_batch()
            self.assertIsNotNone(batch)
        async with DurableTelemetryBuffer(self.directory, self.url, self.agent) as buffer:
            with self.assertRaises(PermissionError):
                await buffer.lease_batch()
            self.assertEqual((await buffer.statistics()).in_batch, 1)
