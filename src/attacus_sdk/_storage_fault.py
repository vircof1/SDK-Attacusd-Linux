"""Classify SQLite storage faults without inferring physical drive failure."""

import errno
import sqlite3
from dataclasses import dataclass

_SQLITE_FAULTS = {
    sqlite3.SQLITE_BUSY: "contention",
    sqlite3.SQLITE_LOCKED: "contention",
    sqlite3.SQLITE_IOERR: "io_error",
    sqlite3.SQLITE_READONLY: "read_only",
    sqlite3.SQLITE_FULL: "full",
    sqlite3.SQLITE_CORRUPT: "corrupt",
    sqlite3.SQLITE_NOTADB: "corrupt",
    sqlite3.SQLITE_CANTOPEN: "unavailable",
    sqlite3.SQLITE_PERM: "unavailable",
}
_OS_FAULTS = {
    errno.EIO: "io_error",
    errno.EROFS: "read_only",
    errno.ENOSPC: "full",
    errno.EDQUOT: "full",
}


@dataclass(frozen=True, slots=True)
class StorageFault:
    """Expose storage diagnostics without copying paths or SQL into health messages."""

    kind: str
    operation: str
    sqlite_code: int | None = None
    sqlite_name: str | None = None
    os_errno: int | None = None

    @property
    def requires_reopen(self) -> bool:
        """Distinguish a latched storage fault from recoverable contention."""
        return self.kind != "contention"


class StorageUnavailableError(RuntimeError):
    """Indicate that durability cannot be confirmed on the current connection."""

    def __init__(self, fault: StorageFault) -> None:
        """Report the operation and classification without exposing private paths."""
        self.fault = fault
        super().__init__(f"Telemetry storage unavailable during {fault.operation}: {fault.kind}")


def classify_storage_error(error: BaseException, operation: str) -> StorageFault | None:
    """Preserve the extended SQLite code and classify by its low-byte primary code."""
    if isinstance(error, sqlite3.DatabaseError):
        code = getattr(error, "sqlite_errorcode", None)
        if isinstance(code, int):
            # For example, SQLITE_IOERR_FSYNC shares the low byte of SQLITE_IOERR.
            kind = _SQLITE_FAULTS.get(code & 0xFF)
            if kind is None and isinstance(error, (sqlite3.IntegrityError, sqlite3.ProgrammingError)):
                return None
            return StorageFault(
                kind or "sqlite_error", operation, code, getattr(error, "sqlite_errorname", None)
            )
        if not isinstance(error, (sqlite3.IntegrityError, sqlite3.ProgrammingError)):
            return StorageFault("sqlite_error", operation)
    # A policy PermissionError raised by the SDK carries no operating-system errno.
    if isinstance(error, OSError) and error.errno is not None:
        return StorageFault(_OS_FAULTS.get(error.errno, "unavailable"), operation, os_errno=error.errno)
    return None
