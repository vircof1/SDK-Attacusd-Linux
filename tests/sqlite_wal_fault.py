"""Run opt-in SQLite WAL fault injection against the local Sentinelia fixture."""

import asyncio
import os
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from test_client import GUID, SECRET, ClientTests

from attacus_sdk import AgentClient, AgentOptions, DurableTelemetryBuffer, ServiceHealth


class NativeVfsTest(ClientTests):
    """Exercise genuine SQLite operations against fake WAL syscall failures."""

    async def test_idle_wal_sync_failure_downgrades_status(self):
        """Fault a real WAL sync after startup and use HTTP to observe the downgrade."""
        mode = os.environ["ATTACUS_FAULT_MODE"]
        self.assertIn(mode, ("eio", "stall"))
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name)
        marker = path / "sync-fault"
        os.environ["ATTACUS_FAULT_WAL"] = str(path / "telemetry.sqlite3-wal")
        os.environ["ATTACUS_FAULT_MARKER"] = str(marker)
        reporter = ServiceHealth()
        reporter.report(True)
        buffer = DurableTelemetryBuffer(
            path, self.base_url, GUID, operation_timeout=0.4, health_probe_interval=1
        )
        async with buffer:
            client = AgentClient(
                AgentOptions(self.base_url, GUID, SECRET, heartbeat_interval=1),
                telemetry_buffer=buffer,
                telemetry_interval=30,
                service_health=reporter,
            )
            try:
                await client.start()
                await self.wait_for_health_requests(1)
                async with asyncio.timeout(2):
                    while not client._delivery._empty:
                        await asyncio.sleep(0.005)
                marker.touch()
                await self.wait_for_health_requests(2)
                self.assertEqual(
                    [sample["valorBooleano"] for _, sample in self.health_requests], [True, False]
                )
                self.assertEqual((await client.get_state()).context.agent.guid, GUID)
                fault = client.storage_fault
                print(f"{mode}: {fault}", flush=True)
                self.assertEqual(fault.operation, "probe_storage")
                if mode == "eio":
                    self.assertEqual(fault.kind, "io_error")
                    self.assertEqual(fault.sqlite_code, sqlite3.SQLITE_IOERR_FSYNC)
                else:
                    self.assertEqual(fault.kind, "timeout")
                sequence = client.last_heartbeat.sequence
                async with asyncio.timeout(2):
                    while client.last_heartbeat.sequence <= sequence:
                        await asyncio.sleep(0.005)
                marker.unlink()
                await asyncio.sleep(0.10)
                self.assertEqual(client.storage_fault, fault)
            finally:
                marker.unlink(missing_ok=True)
                await client.close()
        async with buffer:
            self.assertIsNone(buffer.storage_fault)


if __name__ == "__main__":
    unittest.main(defaultTest="NativeVfsTest.test_idle_wal_sync_failure_downgrades_status")
