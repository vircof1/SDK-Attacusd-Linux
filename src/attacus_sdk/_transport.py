"""HTTP transport shared by Sentinelia operations."""

import asyncio
import ipaddress
import math
import socket
import ssl
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

import aiohttp
from aiohttp.abc import AbstractResolver, ResolveResult

from ._dns import Addresses, FamilyResolver
from .options import normalize_base_url


class HeartbeatConnectionError(ConnectionError):
    """Indicate that no candidate completed the heartbeat transport attempt."""


class _AddressResolver(AbstractResolver):
    """Give aiohttp numeric candidates while leaving the HTTPS hostname intact."""

    def __init__(self, addresses: Addresses, family: socket.AddressFamily) -> None:
        """Bind this connector to the selected addresses and family."""
        self._addresses = addresses
        self._family = family

    async def resolve(
        self, host: str, port: int = 0, family: int = socket.AF_INET
    ) -> list[ResolveResult]:
        """Map the original hostname to the selected numeric connection targets."""
        return [
            ResolveResult(
                hostname=host,
                host=address,
                port=port,
                family=self._family,
                proto=socket.IPPROTO_TCP,
                flags=socket.AI_NUMERICHOST,
            )
            for address in self._addresses
        ]

    async def close(self) -> None:
        """Release the resolver interface without owning DNS or socket resources."""


@dataclass(frozen=True, slots=True)
class HttpResponse:
    """Response data retained after the underlying HTTP response is closed."""

    status: int
    headers: Mapping[str, str]
    body: bytes


class HttpTransport:
    """Own the HTTP session and select a direct address family for each heartbeat."""

    def __init__(
        self,
        base_url: str,
        *,
        tls_context: ssl.SSLContext | None = None,
        family_probe_timeout: float = 2.0,
    ) -> None:
        """Set the installation URL and keep normal hostname verification for TLS."""
        normalized = normalize_base_url(base_url)
        url = urlsplit(normalized)
        if not math.isfinite(family_probe_timeout) or family_probe_timeout <= 0:
            raise ValueError("The heartbeat family probe timeout must be positive and finite")
        self._api_url = normalized + "api/agentes/v1/"
        self._host = url.hostname
        self._port = url.port if url.port is not None else (443 if url.scheme == "https" else 80)
        self._tls = tls_context if tls_context is not None else True
        self._dns = FamilyResolver()
        self._preferred_family = socket.AF_INET
        self._family_probe_timeout = family_probe_timeout
        self._address_cursor = 0
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> "HttpTransport":
        """Open the pooled session for operations other than heartbeat."""
        if self._session is not None:
            raise RuntimeError("HTTP transport is already open")
        self._session = self._open_session()
        return self

    @staticmethod
    def _open_session(connector: aiohttp.TCPConnector | None = None) -> aiohttp.ClientSession:
        """Apply the same HTTP defaults to pooled and direct connections."""
        return aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=None),
            cookie_jar=aiohttp.DummyCookieJar(),
            headers={"Accept": "application/json"},
        )

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        """Close the pooled session and allow the transport to be reopened."""
        session = self._session
        self._session = None
        if session is not None:
            await session.close()

    async def request(
        self,
        method: str,
        route: str,
        *,
        timeout: float,
        body: bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> HttpResponse:
        """Send bytes under a deadline that includes response body reads."""
        if self._session is None:
            raise RuntimeError("HTTP transport is closed")
        request_headers = {"Content-Type": "application/json"} if body is not None else {}
        if headers is not None:
            request_headers.update(headers)

        async with asyncio.timeout(timeout):
            if method == "POST" and route == "heartbeat":
                return await self._heartbeat(body, request_headers, timeout)
            return await self._send(self._session, method, route, body, request_headers)

    async def _heartbeat(
        self, body: bytes | None, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        """Resolve both families and retry only transport failures with the same bytes."""
        preferred = self._preferred_family
        alternate = socket.AF_INET6 if preferred == socket.AF_INET else socket.AF_INET
        self._preferred_family = alternate
        try:
            address = ipaddress.ip_address(self._host)
        except ValueError:
            pass
        else:
            family = socket.AF_INET if address.version == 4 else socket.AF_INET6
            async with asyncio.timeout(None) as unbounded_probe:
                return await self._send_heartbeat_family(
                    family, (self._host,), body, headers, unbounded_probe
                )

        first = self._dns.start(self._host, self._port, preferred)
        second = self._dns.start(self._host, self._port, alternate)
        last_error: Exception | None = None
        for family, lookup in ((preferred, first), (alternate, second)):
            # Reserve time for fallback only if the alternate lookup can provide a target.
            use_probe = family == preferred and self._may_have_addresses(second)
            delay = max(0.01, min(self._family_probe_timeout, timeout / 3)) if use_probe else None
            probe = asyncio.timeout(delay)
            try:
                async with probe:
                    # Expiring the probe must leave the shared DNS lookup available to later calls.
                    addresses = await asyncio.shield(lookup)
                    if addresses:
                        return await self._send_heartbeat_family(
                            family, addresses, body, headers, probe
                        )
            except (socket.gaierror, HeartbeatConnectionError) as error:
                last_error = error
            except TimeoutError as error:
                if not probe.expired():
                    raise
                last_error = error
        raise HeartbeatConnectionError("No reachable heartbeat address family") from last_error

    @staticmethod
    def _may_have_addresses(lookup: asyncio.Task[Addresses]) -> bool:
        """Check whether the alternate family can still provide a connection target."""
        if not lookup.done():
            return True
        return not lookup.cancelled() and lookup.exception() is None and bool(lookup.result())

    async def _send_heartbeat_family(
        self,
        family: socket.AddressFamily,
        addresses: Addresses,
        body: bytes | None,
        headers: Mapping[str, str],
        probe: asyncio.Timeout,
    ) -> HttpResponse:
        """Try each numeric address while preserving the original Host and TLS name."""
        start = self._address_cursor % len(addresses)
        self._address_cursor += 1
        last_error = None
        for address in addresses[start:] + addresses[:start]:
            # Pin the socket to this address while keeping the URL hostname for Host and TLS.
            connector = aiohttp.TCPConnector(
                family=family,
                resolver=_AddressResolver((address,), family),
                force_close=True,
                use_dns_cache=False,
            )
            async with self._open_session(connector) as session:
                try:
                    response = await self._open_response(
                        session, "POST", "heartbeat", body, headers
                    )
                except aiohttp.ClientConnectionError as error:
                    last_error = error
                    continue

                async with response:
                    if response.status != 200:
                        # An HTTP response wins over the probe. Its body has the overall deadline.
                        probe.reschedule(None)
                        return await self._read_response(response)
                    try:
                        return await self._read_response(response)
                    except (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError) as error:
                        last_error = error
        raise HeartbeatConnectionError(
            "Heartbeat connection or successful response failed"
        ) from last_error

    async def _send(
        self,
        session: aiohttp.ClientSession,
        method: str,
        route: str,
        body: bytes | None,
        headers: Mapping[str, str],
    ) -> HttpResponse:
        """Send one request and return retryable HTTP statuses without reading their body."""
        async with await self._open_response(session, method, route, body, headers) as response:
            return await self._read_response(response)

    async def _open_response(
        self,
        session: aiohttp.ClientSession,
        method: str,
        route: str,
        body: bytes | None,
        headers: Mapping[str, str],
    ) -> aiohttp.ClientResponse:
        """Wait for response headers with TLS verification and redirects disabled."""
        return await session.request(
            method,
            self._api_url + route,
            data=body,
            headers=headers,
            allow_redirects=False,
            ssl=self._tls,
        )

    @staticmethod
    async def _read_response(response: aiohttp.ClientResponse) -> HttpResponse:
        """Copy a response, allowing Retry-After to take effect even if its body stalls."""
        body = (
            b""
            if response.status in {408, 429} or response.status >= 500
            else await response.read()
        )
        return HttpResponse(response.status, response.headers, body)
