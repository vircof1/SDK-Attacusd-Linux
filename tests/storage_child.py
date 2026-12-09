"""Enter a real SQLite transaction and stop immediately before it can commit."""

import asyncio
import sys
import threading
from datetime import UTC, datetime

from attacus_sdk.buffer import DurableTelemetryBuffer
from attacus_sdk.telemetry import IngestionResult


def hold_transaction() -> None:
    """Signal the parent while the worker holds the uncommitted write lock."""
    print("transaction open", flush=True)
    threading.Event().wait()


def install_trap(buffer: DurableTelemetryBuffer, operation: str) -> None:
    """Install a connection-local SQLite trigger to stop inside one transaction."""
    db = buffer._connection()
    db.create_function("hold_transaction", 0, hold_transaction)
    db.execute(
        f"CREATE TEMP TRIGGER stop_in_transaction AFTER {operation} ON observations "
        "BEGIN SELECT hold_transaction(); END"
    )


async def main() -> None:
    """Open the supplied disposable database and execute the selected transaction."""
    directory, url, guid, mode = sys.argv[1:5]
    async with DurableTelemetryBuffer(directory, url, guid) as buffer:
        if mode == "prepare":
            await buffer._call(install_trap, buffer, "UPDATE OF batch_id")
            await buffer.lease_batch()
        else:
            batch = await buffer.lease_batch()
            await buffer._call(install_trap, buffer, "DELETE")
            now = datetime.now(UTC)
            await buffer.complete_batch(
                IngestionResult(
                    batch.request_id,
                    "synthetic",
                    now,
                    now,
                    len(batch.observation_ids),
                    0,
                    (),
                    None,
                )
            )


if __name__ == "__main__":
    asyncio.run(main())
