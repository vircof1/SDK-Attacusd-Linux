"""Enforce one local owner per installation and agent on Linux."""

import fcntl
import os
import stat
from hashlib import sha256
from pathlib import Path
from tempfile import gettempdir
from uuid import UUID


class AgentAlreadyRunningError(RuntimeError):
    """Indicate that another client holds the local identity lock."""


class AgentOwnership:
    """Keep an advisory flock for the lifetime of the active client."""

    def __init__(self, base_url: str, guid: UUID) -> None:
        """Derive a filesystem-safe lock name from the normalized identity."""
        key = sha256(f"{base_url}\n{guid}".encode("utf-8")).hexdigest()
        self._filename = key + ".lock"
        self._descriptor: int | None = None

    def __enter__(self) -> "AgentOwnership":
        """Open a private per-user lock file and acquire it without waiting."""
        uid = os.getuid()
        directory = Path(gettempdir()) / f"attacus-sdk-{uid}"
        directory.mkdir(mode=0o700, exist_ok=True)
        parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            status = os.fstat(parent)
            if status.st_uid != uid or status.st_mode & 0o077:
                raise PermissionError(
                    "The agent lock directory must be private to the current user"
                )
            descriptor = os.open(
                self._filename,
                os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK,
                0o600,
                dir_fd=parent,
            )
        finally:
            os.close(parent)
        try:
            status = os.fstat(descriptor)
            if not stat.S_ISREG(status.st_mode) or status.st_uid != uid or status.st_mode & 0o077:
                raise PermissionError("The agent lock must be a private regular file")
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise AgentAlreadyRunningError(
                    "Another client owns this local agent identity"
                ) from None
        except BaseException:
            os.close(descriptor)
            raise
        self._descriptor = descriptor
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        """Release the lock by closing its descriptor without unlinking the inode."""
        if self._descriptor is not None:
            os.close(self._descriptor)
            self._descriptor = None
