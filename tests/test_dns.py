"""Verify independent family lookups, cancellation and handling of native records."""

import asyncio
import socket
import unittest
from unittest.mock import patch

from attacus_sdk._dns import FamilyResolver


class FamilyResolverTests(unittest.IsolatedAsyncioTestCase):
    """Exercise the system resolver and deterministic failures on either family."""

    async def test_resolves_loopback_for_both_families(self):
        """Resolve each family through the Ubuntu system resolver."""
        resolver = FamilyResolver()
        ipv4, ipv6 = await asyncio.gather(
            resolver.resolve("localhost", 443, socket.AF_INET),
            resolver.resolve("localhost", 443, socket.AF_INET6),
        )
        self.assertIn("127.0.0.1", ipv4)
        self.assertIn("::1", ipv6)

    async def test_a_stalled_family_does_not_block_the_other(self):
        """Exercise a stalled first lookup in both directions without a timing race."""
        loop = asyncio.get_running_loop()
        original = loop.getaddrinfo
        for stalled, reachable in (
            (socket.AF_INET, socket.AF_INET6),
            (socket.AF_INET6, socket.AF_INET),
        ):
            with self.subTest(stalled=stalled):
                resolver = FamilyResolver()
                entered = asyncio.Event()
                release = asyncio.Event()

                async def lookup(hostname, port, *, family, **options):
                    """Hold the selected family before calling the real resolver."""
                    if family == stalled:
                        entered.set()
                        await release.wait()
                    return await original(hostname, port, family=family, **options)

                with patch.object(loop, "getaddrinfo", side_effect=lookup):
                    pending = resolver.start("localhost", 443, stalled)
                    try:
                        await asyncio.wait_for(entered.wait(), 1)
                        addresses = await asyncio.wait_for(
                            resolver.resolve("localhost", 443, reachable), 1
                        )
                        self.assertTrue(addresses)
                        self.assertFalse(pending.done())
                    finally:
                        release.set()
                        await pending

    async def test_cancelled_waiter_keeps_shared_lookup_alive(self):
        """Cancel one wait while letting the original lookup serve another caller."""
        resolver = FamilyResolver()
        release = asyncio.Event()
        entered = asyncio.Event()

        async def lookup(*args, **kwargs):
            """Block a lookup until the cancelled waiter has returned."""
            entered.set()
            await release.wait()
            return [
                (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", 443))
            ]

        with patch.object(
            asyncio.get_running_loop(), "getaddrinfo", side_effect=lookup
        ) as mock_lookup:
            waiter = asyncio.create_task(resolver.resolve("localhost", 443, socket.AF_INET))
            await asyncio.wait_for(entered.wait(), 1)
            pending = resolver.start("LOCALHOST", 443, socket.AF_INET)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            self.assertFalse(pending.done())
            release.set()
            self.assertEqual(await pending, ("127.0.0.1",))
            mock_lookup.assert_awaited_once_with(
                "localhost",
                443,
                family=socket.AF_INET,
                type=socket.SOCK_STREAM,
                proto=socket.IPPROTO_TCP,
                flags=0,
            )

    async def test_ipv6_scope_and_mapped_addresses(self):
        """Keep scoped IPv6 and discard duplicate and IPv4-mapped records."""
        records = [
            (socket.AF_INET6, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", endpoint)
            for endpoint in [
                ("fe80::1", 443, 0, 4),
                ("fe80::1", 443, 0, 4),
                ("::ffff:127.0.0.1", 443, 0, 0),
            ]
        ]
        with patch.object(asyncio.get_running_loop(), "getaddrinfo", return_value=records):
            addresses = await FamilyResolver().resolve("example.test", 443, socket.AF_INET6)
        self.assertEqual(addresses, ("fe80::1%4",))
