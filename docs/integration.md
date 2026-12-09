# Integration reference

## Client lifetime

Construct `AgentOptions` from a base URL, provisioned agent GUID and persistent secret. Options also accept a heartbeat interval and request and family probe timeouts in seconds. A shorter local heartbeat interval can make heartbeats more frequent than the SDK's interpretation of the server recommendation.

`await client.start()` opens a session and reads the effective configuration. It attempts the first heartbeat before returning. Inspect `last_heartbeat` for the most recent accepted sequence and `configuration` for the last applied configuration. If authentication is refused, `authentication_failure` explains the suspension. `await client.wait()` reports a background control fault or returns after an orderly close.

```python
client = AgentClient(options)
try:
    await client.start()
    if client.authentication_failure is None:
        state = await client.get_state()
        print(state.context.agent.guid, state.life_state)
    await client.wait()
finally:
    await client.close()
```

`get_state()` shares a bounded queue with DDNS. It reads the current server snapshot without changing the client's expiry or sending an extra heartbeat. Returned snapshots omit the Bearer token.

## Service health

The SDK publishes the reserved `agent/statusAgent` boolean over the live session. The service owner keeps the `ServiceHealth` handle private and renews its report after checking the service's own dependencies. External consumers can read `client.status_agent` through the future service contract. The contract should keep the reporting handle and Sentinelia credentials inside the service.

```python
from attacus_sdk import AgentClient, ServiceHealth

health = ServiceHealth(valid_for=90)
client = AgentClient(options, service_health=health, status_agent_interval=30)

# The service calls this with the result of each health check.
health.report(healthy=True)

# Report a detected failure as soon as the service observes it.
health.report(healthy=False)
```

The effective value starts at `false`. `true` requires a fresh affirmative service report and a usable SDK session, heartbeat, configuration and configured telemetry delivery. Use a health check interval shorter than `valid_for`. An expired affirmative report becomes `false` even when heartbeats continue. `status_agent_delivery_failure` reports trouble publishing the signal separately from business telemetry errors.

Generic `record_telemetry()`, direct `buffer.enqueue()` and `TelemetryCatalog` reject the reserved identity. The guard also covers case and surrounding whitespace aliases, regardless of tag. The service can expose ordinary telemetry submissions and read-only health as separate operations. The Python API boundary does not provide isolation from code that has direct access to the agent's credentials or its process.

## DDNS

`await client.get_ddns_page(limit=100, cursor=None)` returns one page. Use `await client.get_ddns_concessions()` to read all pages. A repeated cursor raises `ProtocolError`. A concession version is a Python integer and is sent as a canonical decimal string.

```python
from attacus_sdk import DdnsDesiredState, DdnsIntention

concessions = await client.get_ddns_concessions()
if concessions:
    concession = concessions[0]
    intention = DdnsIntention.for_concession(concession, DdnsDesiredState.observed())
    result = await client.send_ddns_intention(intention)
    print(result.outcome, result.is_published)
```

The example requires a concession that permits observed mode. Declared intentions support IPv4, IPv6, CNAME and MX, including `DdnsDesiredState.mx(".", 0)` for Null MX. The server decides authority. Keep the intention's UUID, version and values if the application needs to repeat it across a restart. A stale version raises `ApiError` with the server's `current_version` when supplied. Read the concession again before deciding on a new intention.

## Telemetry

Use a `DurableTelemetryBuffer` for the same installation and agent. `record_telemetry()` commits to SQLite before returning an accepted `EnqueueResult`. It also works before network startup when the buffer is already open. A service that must report during a disk failure can start the client with a configured unopened buffer and attempt to open the buffer independently. The client keeps publishing `false` while the buffer is unavailable. Inspect `client.storage_fault` for the in-memory diagnosis and see [storage recovery](operations.md#storage-failures-and-degraded-operation).

```python
from datetime import UTC, datetime
from decimal import Decimal

from attacus_sdk import (
    AgentClient, DurableTelemetryBuffer, SignalDefinition, TelemetryObservation, TelemetryType,
)

signal = SignalDefinition("system", "reading_duration", TelemetryType.DURATION, unit="s")
observation = TelemetryObservation(signal, Decimal("0.0123"), datetime.now(UTC))
async with DurableTelemetryBuffer("./agent-data", options.base_url, options.agent_guid) as buffer:
    client = AgentClient(options, telemetry_buffer=buffer)
    try:
        result = await client.record_telemetry(observation)
        if result.accepted:
            await client.start()
            await client.wait()
    finally:
        await client.close()
```

The SDK supports number, boolean, text, state, JSON object, duration and whole-second UTC moment observations. `Decimal` preserves exact fractional values. Signal definitions can carry tags, units, human descriptions and metadata. `TelemetryCatalog` optionally accompanies emission batches. The catalog is registered with observations through the same ingestion route.

For retryable submissions, allocate a UUID before the first attempt and pass it as `observation_id` to `client.record_telemetry()` or `buffer.enqueue()`. Keep the UUID, observation and priority with the source event if a retry can cross a process restart. A cancellation or timeout can leave the caller without a result after SQLite has committed. Repeating the same submission with its UUID returns the original enqueue receipt, even after the observation has left the outbox. Reusing the UUID with different observation bytes, definition bytes or priority returns `observation_id_conflict`. Each submission that omits the UUID is treated as a new observation.

The enqueue receipt confirms the local commit. Use the ingestion result to track the server's response. [Receipt storage and migration](operations.md#enqueue-receipts)

With manual consumption, `lease_batch()` reserves one batch. Pass a decoded success response, the leased `request_id` and the number of leased `observation_ids` to `attacus_sdk.telemetry.parse_ingestion()`. Use `await buffer.complete_batch(result)` for the validated result, or call `buffer.release_batch(batch.request_id)` to make the durable batch eligible for replay. A caller should choose one consumer for each open buffer.
