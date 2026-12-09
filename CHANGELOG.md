# Release notes

## 0.3.2

`LocalObservation` accepts optional per-sample `detail` and `metadata`. The outbox preserves both through delivery and includes them when matching retries. Existing receipts retain their fingerprints.

## 0.3.1

`AgentClient.probe_connection()` validates login and configuration for provisioning without sending a heartbeat, publishing health or opening an outbox.

## 0.3.0

Linux hosts can register signal definitions, enqueue observations for a verified Unix producer, recover the same effective timestamps on retry, expire local receipts and read durable delivery counters. Schema version 4 preserves the observations, prepared batches and legacy receipts from prior schemas.

## 0.2.2

Telemetry producers can supply an `observation_id` before enqueueing and reuse it after cancellation or timeout. A transactional receipt prevents duplicate enqueueing after delivery or restart. Buffer schema version 3 upgrades versions 1 and 2 while preserving prepared batches.

## 0.2.1

SQLite I/O errors and stalled operations now force `agent/statusAgent` to `false` while the control session keeps running. A periodic WAL write probe also covers idle buffers. A hard fault pauses durable work until a verified reopen. Buffer schema version 2 upgrades version 1 in place and retains prepared batches.

## 0.2.0

The reserved `agent/statusAgent` boolean reports global service health. The SDK publishes it through the live session independently of SQLite. The host supplies fresh health reports through a private `ServiceHealth` handle. Generic telemetry and catalogs cannot write the reserved identity.

## 0.1.0

The first Linux release implements the eight Sentinelia agent routes. It includes asynchronous session control, IPv4 and IPv6 heartbeat transport, DDNS reading and intentions, typed telemetry, and a SQLite outbox that preserves prepared batches across process restarts.

The buffer uses the Python SDK's own SQLite format. The Windows C# buffer and the reference SDK's independent generic queue are outside this release. Deployment, provisioning and the interactive Linux service belong to the future agent.
