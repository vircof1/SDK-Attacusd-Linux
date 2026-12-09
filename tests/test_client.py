"""Verify login and control operations through the normal HTTP transport."""

import asyncio
import os
import socket
import sqlite3
import sys
import threading
import unittest
from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID, uuid4

import yaml
from aiohttp import web

from attacus_sdk import (
    STATUS_AGENT_CATEGORY,
    STATUS_AGENT_KEY,
    AgentAlreadyRunningError,
    AgentClient,
    AgentOptions,
    ApiError,
    DdnsDesiredState,
    DdnsIntention,
    ProtocolError,
    ServiceHealth,
    StorageUnavailableError,
)
from attacus_sdk.buffer import DurableTelemetryBuffer
from attacus_sdk.telemetry import SignalDefinition, TelemetryObservation, TelemetryType

CONTRACT = Path(__file__).parent / "fixtures" / "openapi.yaml"
GUID = UUID("123e4567-e89b-42d3-a456-426614174000")
SECRET = "synthetic-test-secret-" + "x" * 24


class ClientTests(unittest.IsolatedAsyncioTestCase):
    """Drive an agent against a local server with independent response fixtures."""

    @classmethod
    def setUpClass(cls):
        """Load the successful login example from the pinned OpenAPI document."""
        cls.paths = yaml.safe_load(CONTRACT.read_bytes())["paths"]
        cls.login_fixture = cls.example("POST", "login", "accepted")

    @classmethod
    def example(cls, method, operation, name, status="200"):
        """Clone an OpenAPI example so tests may alter it independently."""
        content = cls.paths[f"/api/agentes/v1/{operation}"][method.lower()]["responses"][status][
            "content"
        ]
        return deepcopy(content["application/json"]["examples"][name]["value"])

    async def asyncSetUp(self):
        """Start an ephemeral server below a non-root installation path."""
        self.corrupt = None
        self.login_requests = []
        self.login_bodies = []
        self.refresh_bodies = []
        self.refresh_replays = {}
        self.operations = []
        self.active_session = self.login_fixture["sesion"]
        self.lose_login = False
        self.lose_refresh = False
        self.request_configuration = False
        self.configuration_unavailable = False
        self.required_secret = None
        self.state_denied = False
        self.ddns_empty = False
        self.ddns_cycle = False
        self.ddns_cursors = []
        self.lose_intention = False
        self.intention_bodies = []
        self.applied_intentions = set()
        self.lose_telemetry = False
        self.telemetry_bodies = []
        self.telemetry_results = {}
        self.telemetry_received = asyncio.Event()
        self.telemetry_mode = "accepted"
        self.pause_telemetry = False
        self.release_telemetry = asyncio.Event()
        self.health_requests = []
        self.health_unavailable = False
        self.pause_login = False
        self.pause_state = False
        self.login_entered = asyncio.Event()
        self.state_entered = asyncio.Event()
        self.release_requests = asyncio.Event()
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.addCleanup(listener.close)
        listener.bind(("127.0.0.1", 0))
        self.base_url = f"http://127.0.0.1:{listener.getsockname()[1]}/sentinelia"
        app = web.Application()
        app.router.add_post("/sentinelia/api/agentes/v1/login", self.handle_login)
        app.router.add_get("/sentinelia/api/agentes/v1/configuracion", self.handle_configuration)
        app.router.add_post("/sentinelia/api/agentes/v1/heartbeat", self.handle_heartbeat)
        app.router.add_get("/sentinelia/api/agentes/v1/me", self.handle_state)
        app.router.add_post("/sentinelia/api/agentes/v1/session/refresh", self.handle_refresh)
        app.router.add_get("/sentinelia/api/agentes/v1/ddns", self.handle_ddns)
        app.router.add_post(
            "/sentinelia/api/agentes/v1/ddns/{concession}/intenciones", self.handle_intention
        )
        app.router.add_post("/sentinelia/api/agentes/v1/telemetria", self.handle_telemetry)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        self.addCleanup(self.release_requests.set)
        self.addCleanup(self.release_telemetry.set)
        await web.SockSite(runner, listener).start()

    async def handle_login(self, request):
        """Echo correlation and optionally corrupt the response before it is sent."""
        self.operations.append("login")
        self.login_bodies.append(await request.read())
        body = await request.json()
        self.login_entered.set()
        if self.pause_login:
            await self.release_requests.wait()
        self.login_requests.append((request.headers.get("Authorization"), body))
        if self.required_secret is not None and body["secreto"] != self.required_secret:
            return self.error_response(401, "credenciales_invalidas")
        result = deepcopy(self.login_fixture)
        result["requestId"] = body["loginRequestId"]
        if self.corrupt == "request_id":
            result["requestId"] = "incorrect"
        elif self.corrupt == "guid":
            result["agente"]["guid"] = str(uuid4())
        else:
            self.active_session = result["sesion"]
        if self.lose_login:
            self.lose_login = False
            request.transport.close()
        return web.json_response(result)

    async def handle_configuration(self, request):
        """Require the correct Bearer and return policy for the active session."""
        self.operations.append("configuration")
        if self.configuration_unavailable:
            return web.Response(status=503, headers={"Retry-After": "60"})
        return web.json_response(
            self.control_example(request, "GET", "configuracion", "minimalConfiguration")
        )

    async def handle_heartbeat(self, request):
        """Acknowledge the sent sequence or inject a mismatched acknowledgement."""
        self.operations.append("heartbeat")
        result = self.control_example(request, "POST", "heartbeat", "accepted")
        payload = await request.json()
        result["heartbeat"]["seqAceptado"] = payload["seq"] + (
            1 if self.corrupt == "sequence" else 0
        )
        result["coordinacion"]["requiereConfiguracion"] = self.request_configuration
        self.assertEqual(payload["revisionConfiguracionConocida"], "cfg_01K02X1C0Z")
        self.assertNotIn("secreto", payload)
        return web.json_response(result)

    async def handle_state(self, request):
        """Return optional state fields and a sequence beyond IEEE 754 exact range."""
        self.operations.append("me")
        self.state_entered.set()
        if self.pause_state:
            await self.release_requests.wait()
        if self.state_denied:
            return self.error_response(403, "agente_deshabilitado")
        result = self.control_example(request, "GET", "me", "liveSession")
        result["pol"]["ultimoSeq"] = 9_007_199_254_740_993
        if self.corrupt == "session_id":
            result["sesion"]["sessionId"] = "unexpected-session"
        return web.json_response(result)

    def control_example(self, request, method, operation, name):
        """Add the simulated session to an authenticated control example."""
        session = self.active_session
        if request.headers.get("Authorization") != f"Bearer {session['sessionToken']}":
            raise web.HTTPUnauthorized()
        result = self.example(method, operation, name)
        result["sesion"]["sessionId"] = session["sessionId"]
        return result

    async def handle_refresh(self, request):
        """Rotate the fixture session after a request authorized with its predecessor."""
        self.operations.append("refresh")
        self.refresh_bodies.append(await request.read())
        payload = await request.json()
        request_id = payload["refreshRequestId"]
        authorization = request.headers.get("Authorization")
        if request_id in self.refresh_replays:
            expected, result = self.refresh_replays[request_id]
            self.assertEqual(authorization, expected)
            return web.json_response(result)
        previous = self.active_session
        if authorization != f"Bearer {previous['sessionToken']}":
            raise web.HTTPUnauthorized()
        self.assertEqual(payload["sessionIdActual"], previous["sessionId"])
        self.assertEqual(UUID(payload["refreshRequestId"]).version, 7)
        result = self.example("POST", "session/refresh", "refreshed")
        result["requestId"] = payload["refreshRequestId"]
        result["sesion"]["previousSessionId"] = previous["sessionId"]
        if self.corrupt == "previous_session":
            result["sesion"]["previousSessionId"] = "incorrect-session"
        else:
            self.active_session = result["sesion"]
            self.refresh_replays[request_id] = authorization, result
        if self.lose_refresh:
            self.lose_refresh = False
            request.transport.close()
        return web.json_response(result)

    async def handle_ddns(self, request):
        """Return an empty page, two-page result or repeated opaque cursor."""
        if request.headers.get("Authorization") != f"Bearer {self.active_session['sessionToken']}":
            raise web.HTTPUnauthorized()
        cursor = request.query.get("cursor")
        self.ddns_cursors.append(cursor)
        result = self.example("GET", "ddns", "concesionObservada")
        result["paginacion"]["limite"] = int(request.query["limit"])
        row = result["concesiones"][0]
        row["version"] = "18446744073709551615"
        if self.ddns_empty:
            result["concesiones"] = []
        elif cursor is None or self.ddns_cycle:
            result["paginacion"]["siguienteCursor"] = "tail+/=&?%"
        else:
            row["concesionId"] = "01990000-0000-7000-8000-000000000802"
            row["registro"]["nombre"] = "other.example.net."
        return web.json_response(result)

    async def handle_intention(self, request):
        """Apply an intention once and distinguish replay and stale version conflicts."""
        if request.headers.get("Authorization") != f"Bearer {self.active_session['sessionToken']}":
            raise web.HTTPUnauthorized()
        self.intention_bodies.append(await request.read())
        payload = await request.json()
        if payload["versionEsperada"] != "7":
            return self.error_response(409, "version_obsoleta", currentVersion="8")
        response = self.example("POST", "ddns/{concesionId}/intenciones", "accepted", "202")
        intention = payload["solicitudId"]
        if intention in self.applied_intentions:
            response["resultado"] = "repetida"
            return web.json_response(response, status=200)
        self.applied_intentions.add(intention)
        if self.lose_intention:
            self.lose_intention = False
            request.transport.close()
        return web.json_response(response, status=202)

    async def handle_telemetry(self, request):
        """Simulate durable ingestion and replay the response for each batch ID."""
        if request.headers.get("Authorization") != f"Bearer {self.active_session['sessionToken']}":
            raise web.HTTPUnauthorized()
        body = await request.read()
        payload = await request.json()
        observations = payload["observaciones"]
        if (
            observations[0]["categoria"] == STATUS_AGENT_CATEGORY
            and observations[0]["clave"] == STATUS_AGENT_KEY
        ):
            return self.accept_status_agent(body, payload)
        self.telemetry_bodies.append(body)
        if self.telemetry_mode == "bad_request":
            return self.error_response(422, "invalid_observation", validation=[])
        identifier = payload["telemetriaRequestId"]
        if identifier not in self.telemetry_results:
            partial = self.telemetry_mode == "partial"
            result = self.example(
                "POST", "telemetria", "aceptacionParcial" if partial else "aceptacionTotal"
            )
            result["telemetriaRequestId"] = identifier
            result["aceptadas"] = len(payload["observaciones"]) - int(partial)
            self.telemetry_results[identifier] = result
        self.telemetry_received.set()
        if self.pause_telemetry:
            await self.release_telemetry.wait()
        if self.lose_telemetry:
            self.lose_telemetry = False
            request.transport.close()
        result = deepcopy(self.telemetry_results[identifier])
        if self.telemetry_mode == "invalid":
            result["coordinacion"]["requierePolitica"] = "false"
        return web.json_response(result)

    def accept_status_agent(self, body, payload):
        """Observe actual statusAgent values independently of the durable telemetry fixtures."""
        (sample,) = payload["observaciones"]
        self.assertEqual(sample["tipoDato"], "booleano")
        self.assertEqual(sample["definicionSenal"]["tipoDato"], "booleano")
        self.assertNotIn("tag", sample)
        self.assertNotIn("unidad", sample)
        self.health_requests.append((body, sample))
        if self.health_unavailable:
            return web.Response(status=503)
        result = self.example("POST", "telemetria", "aceptacionTotal")
        result["telemetriaRequestId"] = payload["telemetriaRequestId"]
        return web.json_response(result)

    async def wait_for_health_requests(self, count):
        """Wait for a given number of health publications received through HTTP."""
        async with asyncio.timeout(2):
            while len(self.health_requests) < count:
                await asyncio.sleep(0.005)

    async def test_status_agent_defaults_false_then_tracks_the_service_and_expiry(self):
        """Require a fresh explicit report before emitting healthy, and expire it in place."""
        clock = [1_000.0]
        reporter = ServiceHealth(valid_for=5, _clock=lambda: clock[0])
        client = AgentClient(
            AgentOptions(self.base_url, GUID, SECRET),
            service_health=reporter,
            _clock=lambda: clock[0],
        )
        self.addAsyncCleanup(client.close)
        self.assertFalse(client.status_agent)
        await client.start()
        await self.wait_for_health_requests(1)
        reporter.report(True)
        await self.wait_for_health_requests(2)
        self.assertTrue(client.status_agent)
        sample = self.health_requests[1][1]
        validity = datetime.fromisoformat(sample["vigenteHastaUtc"]) - datetime.fromisoformat(
            sample["observadoEnUtc"]
        )
        self.assertEqual(validity.total_seconds(), 5)
        clock[0] += 4
        reporter.report(True)
        await self.wait_for_health_requests(3)
        self.assertTrue(self.health_requests[2][1]["valorBooleano"])
        clock[0] += 5
        client._wake.set()
        await self.wait_for_health_requests(4)
        self.assertEqual(
            [sample["valorBooleano"] for _, sample in self.health_requests],
            [False, True, True, False],
        )
        self.assertFalse(client.status_agent)

    async def test_status_agent_can_report_failure_while_sqlite_is_blocked(self):
        """Publish an application storage failure while an external writer holds SQLite."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        reporter = ServiceHealth()
        reporter.report(True)
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            writer = sqlite3.connect(Path(directory.name) / "telemetry.sqlite3")
            writer.execute("BEGIN IMMEDIATE")
            client = AgentClient(
                AgentOptions(self.base_url, GUID, SECRET),
                telemetry_buffer=buffer,
                service_health=reporter,
            )
            try:
                await client.start()
                await self.wait_for_health_requests(1)
                async with asyncio.timeout(2):
                    while client._delivery._preparing is None:
                        await asyncio.sleep(0.005)
                self.assertFalse(client._delivery._preparing.done())
                reporter.report(False)
                await self.wait_for_health_requests(2)
                self.assertEqual(
                    [sample["valorBooleano"] for _, sample in self.health_requests], [True, False]
                )
                self.assertFalse(client._delivery._preparing.done())
                self.assertFalse(client.status_agent)
            finally:
                writer.close()
                await client.close()

    async def test_status_agent_downgrades_when_sdk_detects_storage_failure(self):
        """Preserve a native extended code while overriding the app's positive report."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        reporter = ServiceHealth()
        reporter.report(True)
        error = sqlite3.OperationalError("disk I/O error")
        error.sqlite_errorcode = sqlite3.SQLITE_IOERR_FSYNC
        error.sqlite_errorname = "SQLITE_IOERR_FSYNC"
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            with patch.object(buffer, "_prepare_batch", side_effect=error):
                client = AgentClient(
                    AgentOptions(self.base_url, GUID, SECRET),
                    telemetry_buffer=buffer,
                    service_health=reporter,
                )
                try:
                    await client.start()
                    await self.wait_for_health_requests(2)
                    self.assertEqual(
                        [sample["valorBooleano"] for _, sample in self.health_requests],
                        [True, False],
                    )
                    self.assertFalse(client.status_agent)
                    self.assertEqual(client.storage_fault.kind, "io_error")
                    self.assertEqual(client.storage_fault.sqlite_code, sqlite3.SQLITE_IOERR_FSYNC)
                    async with asyncio.timeout(2):
                        while client.telemetry_failure is None:
                            await asyncio.sleep(0.005)
                    self.assertIsInstance(client.telemetry_failure, sqlite3.OperationalError)
                finally:
                    await client.close()

    async def test_storage_watchdog_sends_false_while_the_native_worker_is_stalled(self):
        """Keep HTTP and health alive and reject new work before a stalled operation returns."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        reporter = ServiceHealth()
        reporter.report(True)
        release = threading.Event()
        finished = threading.Event()
        buffer = DurableTelemetryBuffer(directory.name, self.base_url, GUID, operation_timeout=0.3)

        def blocked_prepare(*args):
            """Hold the database owner past its deadline and eventually return success."""
            release.wait(10)
            finished.set()

        async with buffer:
            with patch.object(buffer, "_prepare_batch", side_effect=blocked_prepare) as prepare:
                client = AgentClient(
                    AgentOptions(self.base_url, GUID, SECRET),
                    telemetry_buffer=buffer,
                    service_health=reporter,
                )
                try:
                    await client.start()
                    await self.wait_for_health_requests(2)
                    self.assertFalse(finished.is_set())
                    self.assertEqual(
                        [sample["valorBooleano"] for _, sample in self.health_requests], [True, False]
                    )
                    self.assertEqual(client.storage_fault.kind, "timeout")
                    self.assertEqual((await client.get_state()).context.agent.guid, GUID)
                    with self.assertRaises(StorageUnavailableError):
                        await client.record_telemetry(self.observation())
                    with self.assertRaises(StorageUnavailableError):
                        client.retry_telemetry_delivery()
                    with self.assertRaises(StorageUnavailableError):
                        await buffer.close()
                    prepare.assert_called_once()
                    release.set()
                    await buffer.close()
                    self.assertTrue(finished.is_set())
                    self.assertFalse(client.status_agent)
                    self.assertEqual(buffer.storage_fault.kind, "timeout")
                finally:
                    release.set()
                    await client.close()
        async with buffer:
            self.assertIsNone(buffer.storage_fault)

    async def test_idle_write_probe_detects_a_read_only_database(self):
        """Send false for an idle SQLite write failure even when cached reads still work."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        reporter = ServiceHealth()
        reporter.report(True)
        buffer = DurableTelemetryBuffer(directory.name, self.base_url, GUID, health_probe_interval=1)

        def disable_writes():
            """Put the owned SQLite connection in query-only mode after durable startup."""
            db = buffer._connection()
            db.execute("PRAGMA query_only=ON")
            self.assertEqual(db.execute("SELECT 1").fetchone(), (1,))

        async with buffer:
            client = AgentClient(
                AgentOptions(self.base_url, GUID, SECRET),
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
                await buffer._call(disable_writes)
                await self.wait_for_health_requests(2)
                self.assertEqual(
                    [sample["valorBooleano"] for _, sample in self.health_requests], [True, False]
                )
                self.assertEqual(client.storage_fault.operation, "probe_storage")
                self.assertEqual(client.storage_fault.sqlite_code, sqlite3.SQLITE_READONLY)
                self.assertIsNone(client.telemetry_failure)
            finally:
                await client.close()

    async def test_contention_recovers_after_a_durable_probe(self):
        """Classify a real writer lock separately and revalidate storage after it clears."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        reporter = ServiceHealth()
        reporter.report(True)
        buffer = DurableTelemetryBuffer(
            directory.name, self.base_url, GUID, operation_timeout=0.5, health_probe_interval=1
        )
        async with buffer:
            writer = sqlite3.connect(Path(directory.name) / "telemetry.sqlite3")
            self.addCleanup(writer.close)
            writer.execute("BEGIN IMMEDIATE")
            client = AgentClient(
                AgentOptions(self.base_url, GUID, SECRET),
                telemetry_buffer=buffer,
                service_health=reporter,
                telemetry_interval=0.1,
            )
            try:
                await client.start()
                await self.wait_for_health_requests(2)
                self.assertFalse(client.status_agent)
                self.assertFalse(client.storage_fault.requires_reopen)
                self.assertEqual(client.storage_fault.sqlite_code, sqlite3.SQLITE_BUSY)
                writer.rollback()
                await self.wait_for_health_requests(3)
                self.assertIsNone(client.storage_fault)
                self.assertIsNone(client.telemetry_failure)
                self.assertEqual(
                    [sample["valorBooleano"] for _, sample in self.health_requests],
                    [True, False, True],
                )
            finally:
                writer.close()
                await client.close()

    async def test_unopened_storage_starts_the_control_session_in_degraded_mode(self):
        """Keep control live before opening storage and after SQLite rejects a damaged file."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        buffer = DurableTelemetryBuffer(directory.name, self.base_url, GUID)
        reporter = ServiceHealth()
        reporter.report(True)
        client = AgentClient(
            AgentOptions(self.base_url, GUID, SECRET), telemetry_buffer=buffer, service_health=reporter
        )
        self.addAsyncCleanup(client.close)
        await client.start()
        await self.wait_for_health_requests(1)
        self.assertFalse(self.health_requests[0][1]["valorBooleano"])
        filename = Path(directory.name, "telemetry.sqlite3")
        self.assertFalse(filename.exists())
        damaged = b"Invalid SQLite header" * 30
        filename.write_bytes(damaged)
        with self.assertRaises(sqlite3.DatabaseError):
            await buffer.__aenter__()
        self.assertEqual(client.storage_fault.sqlite_code, sqlite3.SQLITE_NOTADB)
        self.assertEqual(filename.read_bytes(), damaged)
        self.assertEqual((await client.get_state()).context.agent.guid, GUID)

    async def test_status_agent_retries_exact_bytes_but_discards_stale_healthy_retry(self):
        """Retry without changing identity and publish failure instead of a superseded healthy sample."""
        clock = [1_000.0]
        reporter = ServiceHealth(_clock=lambda: clock[0])
        reporter.report(True)
        client = AgentClient(
            AgentOptions(self.base_url, GUID, SECRET),
            service_health=reporter,
            _clock=lambda: clock[0],
        )
        self.addAsyncCleanup(client.close)
        self.health_unavailable = True
        await client.start()
        await self.wait_for_health_requests(1)
        async with asyncio.timeout(2):
            while client.status_agent_delivery_failure is None:
                await asyncio.sleep(0.005)
        clock[0] = client._health_delivery._due
        client._wake.set()
        await self.wait_for_health_requests(2)
        self.assertEqual(self.health_requests[0][0], self.health_requests[1][0])
        self.health_unavailable = False
        reporter.report(False)
        await self.wait_for_health_requests(3)
        self.assertFalse(self.health_requests[2][1]["valorBooleano"])
        self.assertNotEqual(self.health_requests[2][0], self.health_requests[1][0])

    @staticmethod
    def error_response(status, code, **details):
        """Return a contractual synthetic error envelope for server simulations."""
        return web.json_response(
            {"ok": False, "requestId": "synthetic", "code": code, "message": "Rejected", **details},
            status=status,
        )

    @staticmethod
    def observation(name="temperature"):
        """Create a deterministic historical observation for delivery tests."""
        return TelemetryObservation(
            SignalDefinition("lab", name, TelemetryType.NUMBER),
            9_007_199_254_740_993,
            datetime(2026, 1, 1, tzinfo=UTC),
        )

    async def test_login_normalizes_identity_and_sends_no_bearer(self):
        """Use the normalized GUID, process boot ID and a UUIDv7 on login."""
        options = AgentOptions(self.base_url, str(GUID).upper(), SECRET)
        client = AgentClient(options)
        async with client._transport:
            result = await client._login()

        authorization, request = self.login_requests[0]
        self.assertIsNone(authorization)
        self.assertEqual(request["secreto"], SECRET)
        self.assertEqual(request["guid"], str(GUID))
        self.assertEqual(UUID(request["loginRequestId"]).version, 7)
        self.assertEqual(request["bootId"], AgentClient(options)._identity.boot_id)
        self.assertEqual(result.agent.guid, GUID)
        self.assertNotIn(result.token, repr(result))
        self.assertNotIn(SECRET, repr(options))

    async def test_mismatched_login_never_replaces_token(self):
        """Preserve the last validated session after a mismatched ID or GUID."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        async with client._transport:
            accepted = await client._login()
            for field in ("request_id", "guid"):
                self.corrupt = field
                with self.subTest(field=field), self.assertRaises(ProtocolError):
                    await client._login()
                self.assertIs(client._grant, accepted)

    async def test_probe_validates_configuration_without_starting_live_work(self):
        """Expose the same validated configuration without a heartbeat or telemetry."""
        configuration = await AgentClient.probe_connection(AgentOptions(self.base_url, GUID, SECRET))
        self.assertEqual(configuration.life_policy.heartbeat_interval_seconds, 30)
        self.assertEqual(self.operations, ["login", "configuration"])
        self.assertEqual(self.health_requests, [])

    async def test_probe_reports_authentication_refusal_without_retry(self):
        """Return a rejected login immediately to the provisioning operator."""
        self.required_secret = "different-synthetic-secret-" + "x" * 32
        with self.assertRaises(ApiError) as fault:
            await AgentClient.probe_connection(AgentOptions(self.base_url, GUID, SECRET))
        self.assertIn(fault.exception.status, {401, 403})
        self.assertEqual(self.operations, ["login"])

    async def test_start_orders_login_configuration_and_heartbeat(self):
        """Use the effective configuration and keep process identity across clients."""
        options = AgentOptions(self.base_url, GUID, SECRET)
        first = AgentClient(options)
        await first.start()
        self.addAsyncCleanup(first.close)
        self.assertEqual(self.operations, ["login", "configuration", "heartbeat"])
        self.assertEqual(first.configuration.life_policy.heartbeat_interval_seconds, 30)
        self.assertEqual(first.last_heartbeat.sequence, 0)
        await first.close()

        second = AgentClient(options)
        await second.start()
        self.addAsyncCleanup(second.close)
        self.assertEqual(second.last_heartbeat.sequence, 1)
        self.assertEqual(self.login_requests[0][1]["bootId"], self.login_requests[1][1]["bootId"])
        child = (
            await self.run_child(
                "-c",
                "import sys; from uuid import UUID; from attacus_sdk._identity import identity_for; "
                "identity = identity_for(sys.argv[1], UUID(sys.argv[2])); print(identity.boot_id, identity.next_sequence())",
                options.base_url,
                str(GUID),
            )
        ).split()
        self.assertNotEqual(child[0], first._identity.boot_id)
        self.assertEqual(child[1], "0")

    async def test_start_rejects_mismatched_heartbeat_acknowledgement(self):
        """A mismatched sequence does not become an acknowledged heartbeat."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        self.corrupt = "sequence"
        with self.assertRaises(ProtocolError):
            await client.start()
        self.assertIsNone(client.last_heartbeat)
        self.assertIsNone(client._grant)

    async def test_state_is_exact_and_does_not_update_the_control_session(self):
        """Keep optional values and large integers while rejecting foreign sessions."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        await client.start()
        self.addAsyncCleanup(client.close)
        expiry = client._expires_at
        state = await client.get_state()
        self.assertEqual(state.last_sequence, 9_007_199_254_740_993)
        self.assertIsNone(state.last_heartbeat_at)
        self.assertNotIn(self.login_fixture["sesion"]["sessionToken"], repr(state))
        self.assertEqual(client._expires_at, expiry)
        self.corrupt = "session_id"
        with self.assertRaises(ProtocolError):
            await client.get_state()
        self.assertEqual(self.operations, ["login", "configuration", "heartbeat", "me", "me"])

    async def test_example_uses_the_sdk_end_to_end_with_synthetic_credentials(self):
        """Run the shipped example against the local server as a separate process."""
        example = Path(__file__).parents[1] / "examples" / "read_state.py"
        env = dict(
            os.environ, ATTACUS_URL=self.base_url, ATTACUS_GUID=str(GUID), ATTACUS_SECRET=SECRET
        )
        stdout = await self.run_child(str(example), env=env)
        self.assertEqual(stdout.strip(), f"Agent {GUID}: vivo")
        self.assertEqual(self.operations, ["login", "configuration", "heartbeat", "me"])

    async def run_child(self, *args, env=None):
        """Capture a bounded child process without stopping the loopback server."""
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            *args,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(child.communicate(), 5)
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()
        self.assertEqual(child.returncode, 0, stderr.decode())
        return stdout.decode()

    async def test_control_worker_renews_at_the_monotonic_deadline(self):
        """Advance time deterministically and require the new token on the next request."""
        time = [1_000.0]
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET), _clock=lambda: time[0])
        await client.start()
        self.addAsyncCleanup(client.close)
        self.assertEqual(client._refresh_at, 1_449)
        time[0] = 1_448
        client._wake.set()
        async with asyncio.timeout(2):
            while client.last_heartbeat.sequence == 0:
                await asyncio.sleep(0)
        self.assertNotIn("refresh", self.operations)
        original = client._grant
        time[0] = 1_449
        client._wake.set()
        async with asyncio.timeout(2):
            while client._grant is original:
                await asyncio.sleep(0)
        self.assertEqual(client._expires_at, 2_349)
        state = await client.get_state()
        self.assertEqual(state.context.session.id, self.active_session["sessionId"])

    async def test_refresh_with_a_foreign_previous_session_keeps_the_token(self):
        """Reject a mismatched refresh without changing live credentials or deadlines."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        await client.start()
        self.addAsyncCleanup(client.close)
        original = client._grant
        expiry = client._expires_at
        self.corrupt = "previous_session"
        with self.assertRaises(ProtocolError):
            await client._refresh()
        self.assertIs(client._grant, original)
        self.assertEqual(client._expires_at, expiry)

    async def test_lost_login_and_refresh_replay_the_same_bytes(self):
        """Drop committed responses and verify both UUID and exact body are replayed."""
        time = [1_000.0]
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET), _clock=lambda: time[0])
        self.lose_login = True
        with patch("attacus_sdk._client.retry_delay", return_value=2.0 / 1000):
            await client.start()
        self.addAsyncCleanup(client.close)
        self.assertEqual(len(self.login_bodies), 2)
        self.assertEqual(*self.login_bodies)

        self.lose_refresh = True
        original = client._grant
        time[0] = 1_449
        client._wake.set()
        async with asyncio.timeout(2):
            while not client._refresh_retry_at:
                await asyncio.sleep(0)
        time[0] = client._refresh_retry_at
        client._wake.set()
        async with asyncio.timeout(2):
            while client._grant is original:
                await asyncio.sleep(0)
        self.assertEqual(len(self.refresh_bodies), 2)
        self.assertEqual(*self.refresh_bodies)
        self.assertEqual(len(self.refresh_replays), 1)

    async def test_http_backoff_leaves_time_for_heartbeat_and_queued_state(self):
        """Honor the server's delay while continuing control and application work."""
        time = [1_000.0]
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET), _clock=lambda: time[0])
        await client.start()
        self.addAsyncCleanup(client.close)
        self.request_configuration = True
        self.configuration_unavailable = True
        time[0] = client._heartbeat_at
        client._wake.set()
        async with asyncio.timeout(2):
            while client._configuration_backoff == 1.0:
                await asyncio.sleep(0)
        retry_at = client._configuration_at
        self.assertEqual(retry_at, time[0] + 60)
        time[0] = client._heartbeat_at
        client._wake.set()
        state = await asyncio.wait_for(client.get_state(), 2)
        self.assertEqual(state.context.agent.guid, GUID)
        self.assertEqual(client._configuration_at, retry_at)
        self.assertEqual(
            self.operations,
            [
                "login",
                "configuration",
                "heartbeat",
                "heartbeat",
                "configuration",
                "heartbeat",
                "me",
            ],
        )

    async def test_expiry_recovers_with_a_new_login(self):
        """Relogin after monotonic expiry without changing the process boot ID."""
        time = [1_000.0]
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET), _clock=lambda: time[0])
        await client.start()
        self.addAsyncCleanup(client.close)
        first = self.login_requests[0][1]
        time[0] = client._expires_at
        with patch("attacus_sdk._client.retry_delay", return_value=0):
            client._wake.set()
            async with asyncio.timeout(2):
                while client.last_heartbeat.sequence == 0:
                    await asyncio.sleep(0)

        new = self.login_requests[1][1]
        self.assertEqual(new["bootId"], first["bootId"])
        self.assertNotEqual(new["loginRequestId"], first["loginRequestId"])
        self.assertEqual(new["sessionIdAnterior"], self.login_fixture["sesion"]["sessionId"])

    async def test_suspended_authentication_can_be_resumed_with_a_corrected_secret(self):
        """Suspend after credential refusal and resume using the supplied replacement."""
        self.required_secret = "z" * 32
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        await client.start()
        self.addAsyncCleanup(client.close)
        self.assertEqual(client.authentication_failure.status, 401)
        client.retry_authentication(self.required_secret)
        state = await asyncio.wait_for(client.get_state(), 2)
        self.assertEqual(state.context.agent.guid, GUID)
        self.assertIsNone(client.authentication_failure)
        self.assertIsNotNone(client.last_heartbeat)

    async def test_administrative_refusal_from_application_work_suspends_control(self):
        """Allow a queued query to report refusal and stop subsequent control work."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        await client.start()
        self.addAsyncCleanup(client.close)
        self.state_denied = True
        with self.assertRaises(ApiError) as error:
            await asyncio.wait_for(client.get_state(), 2)
        self.assertEqual(error.exception.status, 403)
        self.assertEqual(client.authentication_failure.code, "agente_deshabilitado")
        self.assertIsNone(client._grant)

    async def test_ownership_excludes_another_process_and_is_released_on_close(self):
        """A separate process can obtain the same identity only after the owner closes."""
        options = AgentOptions(self.base_url, GUID, SECRET)
        owner = AgentClient(options)
        await owner.start()
        self.addAsyncCleanup(owner.close)
        other = AgentClient(options)
        with self.assertRaises(AgentAlreadyRunningError):
            await other.start()
        program = (
            "import sys\nfrom uuid import UUID\n"
            "from attacus_sdk._ownership import AgentOwnership, AgentAlreadyRunningError\n"
            "try:\n    with AgentOwnership(sys.argv[1], UUID(sys.argv[2])): print('owned')\n"
            "except AgentAlreadyRunningError:\n    print('excluded')\n"
        )
        self.assertEqual(
            (await self.run_child("-c", program, options.base_url, str(GUID))).strip(), "excluded"
        )
        await owner.close()
        self.assertEqual(
            (await self.run_child("-c", program, options.base_url, str(GUID))).strip(), "owned"
        )

    async def test_close_cancels_startup_and_allows_restart(self):
        """Closing during an in-flight login promptly releases the session and lock."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        self.addAsyncCleanup(client.close)
        self.pause_login = True
        startup = asyncio.create_task(client.start())
        await asyncio.wait_for(self.login_entered.wait(), 2)
        await asyncio.wait_for(client.close(), 2)
        with self.assertRaises(asyncio.CancelledError):
            await startup
        self.pause_login = False
        await asyncio.wait_for(client.start(), 2)
        self.assertEqual(client.last_heartbeat.sequence, 0)

    async def test_close_cancels_inflight_and_queued_application_requests(self):
        """Close during one state query and cancel every queued waiter."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        self.addAsyncCleanup(client.close)
        await client.start()
        self.pause_state = True
        active = asyncio.create_task(client.get_state())
        await asyncio.wait_for(self.state_entered.wait(), 2)
        queued = asyncio.create_task(client.get_state())
        await asyncio.sleep(0)
        await asyncio.wait_for(client.close(), 2)
        for request in (active, queued):
            with self.assertRaises(asyncio.CancelledError):
                await request

    async def test_ddns_pagination_preserves_opaque_cursor_and_uint64(self):
        """Page through the scheduler and retain the full unsigned version exactly."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        await client.start()
        self.addAsyncCleanup(client.close)
        rows = await client.get_ddns_concessions(limit=1)
        self.assertEqual([row.name for row in rows], ["router.example.net.", "other.example.net."])
        self.assertEqual(rows[0].version, (1 << 64) - 1)
        self.assertEqual(self.ddns_cursors, [None, "tail+/=&?%"])

    async def test_ddns_empty_page_and_repeated_cursor(self):
        """Accept an empty page and fail a cyclic response without polling forever."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        await client.start()
        self.addAsyncCleanup(client.close)
        self.ddns_empty = True
        self.assertEqual((await client.get_ddns_page()).concessions, ())
        self.ddns_empty = False
        self.ddns_cycle = True
        with self.assertRaises(ProtocolError):
            await asyncio.wait_for(client.get_ddns_concessions(), 2)

    async def test_ddns_intention_acceptance_replay_and_conflict(self):
        """Distinguish acceptance, exact replay and stale versions through real HTTP."""
        client = AgentClient(AgentOptions(self.base_url, GUID, SECRET))
        await client.start()
        self.addAsyncCleanup(client.close)
        concession = UUID("01990000-0000-7000-8000-000000000801")
        state = DdnsDesiredState.ipv4("203.0.113.8")
        first = await client.send_ddns_intention(DdnsIntention(concession, 7, state))
        self.assertEqual(first.outcome, "aceptada")
        self.assertFalse(first.is_published)

        self.lose_intention = True
        with patch("attacus_sdk._client.retry_delay", return_value=0.0):
            repeated = await asyncio.wait_for(
                client.send_ddns_intention(DdnsIntention(concession, 7, state)), 2
            )
        self.assertEqual(repeated.outcome, "repetida")
        self.assertFalse(repeated.is_published)
        self.assertEqual(self.intention_bodies[-1], self.intention_bodies[-2])
        self.assertEqual(len(self.applied_intentions), 2)

        with self.assertRaises(ApiError) as error:
            await client.send_ddns_intention(DdnsIntention(concession, 6, state))
        self.assertEqual(error.exception.status, 409)
        self.assertEqual(error.exception.code, "version_obsoleta")
        self.assertEqual(error.exception.current_version, 8)

    async def test_lost_telemetry_response_replays_durable_batch_after_restart(self):
        """Restart with an uncertain committed batch and verify one server effect."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.lose_telemetry = True
        options = AgentOptions(self.base_url, GUID, SECRET)
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            first = AgentClient(options, telemetry_buffer=buffer)
            self.assertTrue((await first.record_telemetry(self.observation())).accepted)
            try:
                await first.start()
                await asyncio.wait_for(self.telemetry_received.wait(), 2)
            finally:
                await first.close()
            self.assertEqual((await buffer.statistics()).in_batch, 1)
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            second = AgentClient(options, telemetry_buffer=buffer)
            try:
                await second.start()
                async with asyncio.timeout(2):
                    while second.last_ingestion is None:
                        await asyncio.sleep(0)
                self.assertEqual(second.last_ingestion.accepted, 1)
                self.assertEqual((await buffer.statistics()).total, 0)
            finally:
                await second.close()
        self.assertEqual(len(self.telemetry_results), 1)
        self.assertEqual(self.telemetry_bodies[0], self.telemetry_bodies[1])
        self.assertIn(b"9007199254740993", self.telemetry_bodies[0])

    async def wait_for_ingestion(self, client):
        """Wait for the durable result rather than the mock server's response alone."""
        async with asyncio.timeout(3):
            while client.last_ingestion is None:
                await asyncio.sleep(0)
        return client.last_ingestion

    async def test_keyed_enqueue_retry_after_delivery_does_not_queue_another_batch(self):
        """Reconcile a producer retry after delivery deleted its row and the buffer reopened."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        options = AgentOptions(self.base_url, GUID, SECRET)
        observation = self.observation()
        identifier = uuid4()
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            client = AgentClient(options, telemetry_buffer=buffer)
            try:
                enqueued = await client.record_telemetry(observation, observation_id=identifier)
                self.assertEqual(enqueued.observation_id, identifier)
                await client.start()
                self.assertEqual((await self.wait_for_ingestion(client)).accepted, 1)
                self.assertEqual((await buffer.statistics()).total, 0)
            finally:
                await client.close()
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            client = AgentClient(options, telemetry_buffer=buffer)
            retried = await client.record_telemetry(observation, observation_id=identifier)
            self.assertEqual(retried, enqueued)
            self.assertEqual((await buffer.statistics()).total, 0)
            self.assertIsNone(await buffer.lease_batch())
        self.assertEqual(len(self.telemetry_bodies), 1)

    async def test_partial_ingestion_archives_only_rejections(self):
        """Commit accepts, rejects and signal confirmation together and free capacity explicitly."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.telemetry_mode = "partial"
        options = AgentOptions(self.base_url, GUID, SECRET)
        async with DurableTelemetryBuffer(
            directory.name, self.base_url, GUID, max_observations=2
        ) as buffer:
            await buffer.enqueue(self.observation("accepted"))
            observation = self.observation("rejected")
            stored = await buffer.enqueue(observation)
            client = AgentClient(options, telemetry_buffer=buffer)
            try:
                await client.start()
                result = await self.wait_for_ingestion(client)
                self.assertEqual((result.accepted, result.rejected), (1, 1))
                self.assertEqual((await buffer.statistics()).rejected, 1)
                records = {row.definition.key: row.confirmed for row in await buffer.read_signals()}
                self.assertEqual(records, {"accepted": True, "rejected": False})
                (rejection,) = await buffer.read_rejected()
                self.assertEqual(rejection.observation_id, stored.observation_id)
                self.assertEqual(rejection.payload, observation.payload)
                self.assertEqual(rejection.error.index, 1)
                self.assertTrue(await buffer.remove_rejected(stored.observation_id))
                self.assertEqual((await buffer.statistics()).total, 0)
            finally:
                await client.close()

    async def test_invalid_ingestion_pauses_delivery_until_explicit_retry(self):
        """Preserve the batch and keep control alive when acknowledgement is invalid."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.telemetry_mode = "invalid"
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            await buffer.enqueue(self.observation())
            client = AgentClient(AgentOptions(self.base_url, GUID, SECRET), telemetry_buffer=buffer)
            try:
                await client.start()
                async with asyncio.timeout(2):
                    while client.telemetry_failure is None:
                        await asyncio.sleep(0)
                self.assertIsInstance(client.telemetry_failure, ProtocolError)
                self.assertEqual((await buffer.statistics()).in_batch, 1)
                self.assertFalse((await buffer.read_signals())[0].confirmed)
                self.assertEqual((await client.get_state()).context.agent.guid, GUID)
                self.telemetry_mode = "accepted"
                client.retry_telemetry_delivery()
                self.assertEqual((await self.wait_for_ingestion(client)).accepted, 1)
                self.assertEqual(self.telemetry_bodies[0], self.telemetry_bodies[1])
            finally:
                await client.close()

    async def test_permanent_batch_rejection_archives_all_original_observations(self):
        """Preserve a permanent HTTP rejection without fabricating server timestamps."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.telemetry_mode = "bad_request"
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            await buffer.enqueue(self.observation())
            client = AgentClient(AgentOptions(self.base_url, GUID, SECRET), telemetry_buffer=buffer)
            try:
                await client.start()
                self.assertEqual((await self.wait_for_ingestion(client)).rejected, 1)
                (rejection,) = await buffer.read_rejected()
                self.assertIsNone(rejection.received_at)
                self.assertEqual(rejection.error.code, "invalid_observation")
            finally:
                await client.close()

    async def test_blocked_confirmation_does_not_delay_control_traffic(self):
        """Hold an external SQLite write lock after ingestion and advance a heartbeat."""
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.pause_telemetry = True
        time = [1_000.0]
        async with DurableTelemetryBuffer(directory.name, self.base_url, GUID) as buffer:
            await buffer.enqueue(self.observation())
            client = AgentClient(
                AgentOptions(self.base_url, GUID, SECRET),
                telemetry_buffer=buffer,
                _clock=lambda: time[0],
            )
            database = Path(directory.name) / "telemetry.sqlite3"
            try:
                await client.start()
                await asyncio.wait_for(self.telemetry_received.wait(), 2)
                writer = sqlite3.connect(database)
                try:
                    writer.execute("BEGIN IMMEDIATE")
                    self.release_telemetry.set()
                    async with asyncio.timeout(2):
                        while client._delivery._settling is None:
                            await asyncio.sleep(0)
                        time[0] = client._heartbeat_at
                        client._wake.set()
                        while client.last_heartbeat.sequence == 0:
                            await asyncio.sleep(0)
                    self.assertIsNone(client.last_ingestion)
                    self.assertEqual(
                        (await asyncio.wait_for(client.get_state(), 2)).context.agent.guid, GUID
                    )
                finally:
                    writer.close()
                self.assertEqual((await self.wait_for_ingestion(client)).accepted, 1)
            finally:
                await client.close()
