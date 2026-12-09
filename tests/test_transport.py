"""Test shared HTTP behavior against a local server."""

import asyncio
import socket
import unittest

import aiohttp
from aiohttp import web

from attacus_sdk._transport import HttpTransport


class HttpTransportTests(unittest.IsolatedAsyncioTestCase):
    """Verify routing, deadlines and response ownership through actual sockets."""

    async def asyncSetUp(self):
        """Bind an ephemeral server below a non-root installation path."""
        self.received = []
        self.release_body = asyncio.Event()
        app = web.Application()
        app.router.add_route("*", "/instalacion/api/agentes/v1/{operation}", self.handler)

        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.addCleanup(listener.close)
        listener.bind(("127.0.0.1", 0))
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        self.addCleanup(self.release_body.set)
        await web.SockSite(runner, listener).start()
        self.base_url = f"http://127.0.0.1:{listener.getsockname()[1]}/instalacion"

    async def handler(self, request):
        """Echo the request or inject a redirect or stalled response body."""
        self.received.append(request.path)
        operation = request.match_info["operation"]
        if operation == "redirect":
            raise web.HTTPTemporaryRedirect(location="/instalacion/api/agentes/v1/me")
        if operation in {"slow", "unavailable"}:
            status = 200 if operation == "slow" else 503
            response = web.StreamResponse(status=status, headers={"Retry-After": "7"})
            await response.prepare(request)
            await self.release_body.wait()
            return response
        return web.Response(body=await request.read(), content_type=request.content_type)

    async def test_keeps_installation_path_and_request_bytes(self):
        """Preserve the API prefix, media type and exact serialized body."""
        body = b'{"seq":9007199254740993}'
        async with HttpTransport(self.base_url + "/") as transport:
            result = await transport.request("POST", "heartbeat", timeout=2, body=body)

        self.assertEqual(self.received, ["/instalacion/api/agentes/v1/heartbeat"])
        self.assertEqual(result.status, 200)
        self.assertEqual(result.headers["content-type"], "application/json")
        self.assertEqual(result.body, body)

    async def test_does_not_follow_redirects(self):
        """Return the redirect without sending a second request."""
        async with HttpTransport(self.base_url) as transport:
            result = await transport.request("POST", "redirect", timeout=2, body=b"{}")

        self.assertEqual(result.status, 307)
        self.assertEqual(self.received, ["/instalacion/api/agentes/v1/redirect"])

    async def test_deadline_covers_body_and_session_can_continue(self):
        """Time out a stalled body and keep the session usable for a later request."""
        async with HttpTransport(self.base_url) as transport:
            with self.assertRaises(TimeoutError):
                await transport.request("GET", "slow", timeout=0.1)
            result = await transport.request("GET", "me", timeout=2)

        self.assertEqual(
            self.received, ["/instalacion/api/agentes/v1/slow", "/instalacion/api/agentes/v1/me"]
        )
        self.assertEqual(result.status, 200)

    async def test_retryable_response_keeps_headers_without_waiting_for_body(self):
        """Keep backoff headers even if the server never finishes its error body."""
        async with HttpTransport(self.base_url) as transport:
            result = await transport.request("GET", "unavailable", timeout=2)

        self.assertFalse(self.release_body.is_set())
        self.assertEqual(result.status, 503)
        self.assertEqual(result.headers["retry-after"], "7")
        self.assertEqual(result.body, b"")

    async def test_refused_connection_is_distinct_from_timeout(self):
        """Report a connection failure separately from an elapsed deadline."""
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unlistened:
            unlistened.bind(("127.0.0.1", 0))
            url = f"http://127.0.0.1:{unlistened.getsockname()[1]}"
            async with HttpTransport(url) as transport:
                with self.assertRaises(aiohttp.ClientConnectorError):
                    await transport.request("GET", "me", timeout=2)
