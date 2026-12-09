"""Exercise heartbeat transport against real IPv4 and IPv6 HTTPS listeners."""

import asyncio
import socket
import ssl
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import aiohttp
from aiohttp import web

from attacus_sdk._transport import HeartbeatConnectionError, HttpTransport


class HeartbeatTransportTests(unittest.IsolatedAsyncioTestCase):
    """Record the address family, TLS hostname and request bytes at the server."""

    @classmethod
    def setUpClass(cls):
        """Create a short-lived certificate trusted only by this test client."""
        directory = TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cert = Path(directory.name) / "cert.pem"
        key = Path(directory.name) / "key.pem"
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=DNS:localhost",
                "-keyout",
                str(key),
                "-out",
                str(cert),
            ],
            check=True,
            capture_output=True,
        )
        cls.cert = cert
        cls.key = key

    async def asyncSetUp(self):
        """Bind both loopback families to the same HTTPS port."""
        self.received = []
        self.server_names = []
        self.release_body = asyncio.Event()
        self.client_tls = ssl.create_default_context(cafile=self.cert)
        server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_tls.load_cert_chain(self.cert, self.key)
        server_tls.set_servername_callback(self.record_server_name)

        listeners = []
        for family, host in ((socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")):
            listener = socket.socket(family, socket.SOCK_STREAM)
            self.addCleanup(listener.close)
            listener.bind((host, self.port if family == socket.AF_INET6 else 0))
            self.port = listener.getsockname()[1]
            listeners.append(listener)

        app = web.Application()
        app.router.add_post("/api/agentes/v1/heartbeat", self.handle_heartbeat)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        self.addCleanup(self.release_body.set)
        for listener in listeners:
            await web.SockSite(runner, listener, ssl_context=server_tls).start()

    def record_server_name(self, ssl_socket, server_name, context):
        """Capture the client-provided SNI without changing the certificate."""
        self.server_names.append(server_name)

    async def handle_heartbeat(self, request):
        """Record each heartbeat and optionally stall its response body."""
        address = request.transport.get_extra_info("sockname")[0]
        body = await request.read()
        self.received.append((address, request.host, body))
        if address == "127.0.0.1" and body in {b"slow", b"rate", b"busy"}:
            status = {b"slow": 200, b"rate": 429, b"busy": 503}[body]
            response = web.StreamResponse(status=status, headers={"Retry-After": "7"})
            await response.prepare(request)
            await self.release_body.wait()
            return response
        return web.Response(body=body)

    async def test_alternates_families_and_preserves_tls_hostname(self):
        """Require a distinct TLS connection for each heartbeat and verify its host."""
        async with HttpTransport(
            f"https://localhost:{self.port}", tls_context=self.client_tls
        ) as transport:
            for sequence in range(4):
                body = str(sequence).encode()
                response = await transport.request("POST", "heartbeat", timeout=2, body=body)
                self.assertEqual(response.body, body)

        self.assertEqual([address for address, _, _ in self.received], ["127.0.0.1", "::1"] * 2)
        self.assertEqual([host for _, host, _ in self.received], [f"localhost:{self.port}"] * 4)
        self.assertEqual(self.server_names, ["localhost"] * 4)

    async def test_certificate_hostname_mismatch_fails_before_http(self):
        """Route an unrelated hostname to loopback and require TLS to reject it."""
        # The deliberate TLS rejection closes an incoming handshake before HTTP starts.
        loop = asyncio.get_running_loop()
        self.addCleanup(loop.set_debug, loop.get_debug())
        loop.set_debug(False)
        url = f"https://incorrect.example.test:{self.port}"
        async with HttpTransport(url, tls_context=self.client_tls) as transport:
            with patch.object(transport._dns, "_lookup", side_effect=[("127.0.0.1",), ("::1",)]):
                with self.assertRaises(HeartbeatConnectionError) as error:
                    await transport.request("POST", "heartbeat", timeout=2, body=b"{}")

        self.assertEqual(self.received, [])
        self.assertEqual(self.server_names, ["incorrect.example.test"] * 2)
        self.assertIsInstance(
            error.exception.__cause__.__cause__, aiohttp.ClientConnectorCertificateError
        )

    async def test_stalled_success_falls_back_with_identical_bytes(self):
        """Let the first family receive the request before forcing a probe timeout."""
        async with HttpTransport(
            f"https://localhost:{self.port}",
            tls_context=self.client_tls,
            family_probe_timeout=0.2,
        ) as transport:
            response = await transport.request("POST", "heartbeat", timeout=2, body=b"slow")

        self.assertEqual(response.body, b"slow")
        self.assertEqual(
            [(ip, body) for ip, _, body in self.received],
            [("127.0.0.1", b"slow"), ("::1", b"slow")],
        )

    async def test_connection_refusal_falls_back(self):
        """Leave the preferred numeric address unserved and require IPv6 to succeed."""
        async with HttpTransport(
            f"https://localhost:{self.port}", tls_context=self.client_tls
        ) as transport:
            with patch.object(transport._dns, "_lookup", side_effect=[("127.0.0.2",), ("::1",)]):
                response = await transport.request("POST", "heartbeat", timeout=2, body=b"refused")

        self.assertEqual(response.body, b"refused")
        self.assertEqual([(ip, body) for ip, _, body in self.received], [("::1", b"refused")])

    async def test_retryable_http_status_does_not_fall_back(self):
        """Return rate limits and server errors without reading or replaying the body."""
        for body, status in ((b"rate", 429), (b"busy", 503)):
            with self.subTest(status=status):
                async with HttpTransport(
                    f"https://localhost:{self.port}", tls_context=self.client_tls
                ) as transport:
                    response = await transport.request("POST", "heartbeat", timeout=2, body=body)

                self.assertEqual(response.status, status)
                self.assertEqual(response.headers["Retry-After"], "7")
        self.assertEqual(
            [(ip, body) for ip, _, body in self.received],
            [("127.0.0.1", b"rate"), ("127.0.0.1", b"busy")],
        )
