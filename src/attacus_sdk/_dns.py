"""Resolve each TCP address family independently through the system resolver."""

import asyncio
import ipaddress
import socket

type Addresses = tuple[str, ...]
type LookupKey = tuple[str, int, socket.AddressFamily]


class FamilyResolver:
    """Share in-flight DNS work on one event loop without caching completed answers."""

    def __init__(self) -> None:
        """Keep a separate lookup task for each hostname, port and address family."""
        self._pending: dict[LookupKey, asyncio.Task[Addresses]] = {}

    def start(
        self, hostname: str, port: int, family: socket.AddressFamily
    ) -> asyncio.Task[Addresses]:
        """Start or reuse one lookup without waiting for either address family."""
        if family not in (socket.AF_INET, socket.AF_INET6):
            raise ValueError("An explicit IPv4 or IPv6 socket family is required")
        key = (hostname.lower(), port, family)
        task = self._pending.get(key)
        if task is None:
            task = asyncio.create_task(self._lookup(*key))
            self._pending[key] = task
            task.add_done_callback(lambda completed: self._finish(key, completed))
        return task

    async def resolve(self, hostname: str, port: int, family: socket.AddressFamily) -> Addresses:
        """Wait for one family while allowing other callers to keep using its lookup."""
        return await asyncio.shield(self.start(hostname, port, family))

    def _finish(self, key: LookupKey, task: asyncio.Task[Addresses]) -> None:
        """Remove the matching lookup and retrieve any error after all waiters leave."""
        if self._pending.get(key) is task:
            del self._pending[key]
        if not task.cancelled():
            task.exception()

    async def _lookup(self, hostname: str, port: int, family: socket.AddressFamily) -> Addresses:
        """Return unique numeric addresses with IPv6 scope and without mapped IPv4."""
        # Explicit zero flags avoid AI_ADDRCONFIG and AI_V4MAPPED filtering.
        records = await asyncio.get_running_loop().getaddrinfo(
            hostname,
            port,
            family=family,
            type=socket.SOCK_STREAM,
            proto=socket.IPPROTO_TCP,
            flags=0,
        )
        addresses = []
        for record_family, _, _, _, endpoint in records:
            if record_family != family:
                continue
            address = endpoint[0]
            if family == socket.AF_INET6:
                if ipaddress.IPv6Address(address).ipv4_mapped is not None:
                    continue
                if endpoint[3] and "%" not in address:
                    address = f"{address}%{endpoint[3]}"
            addresses.append(address)
        return tuple(dict.fromkeys(addresses))
