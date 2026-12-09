# Attacus SDK for Python

Attacus is an asynchronous Python SDK for provisioned Sentinelia agents on Linux. It opens and renews sessions, sends proof-of-life heartbeats, reads effective configuration and agent state, submits DDNS intentions, and delivers telemetry from a durable SQLite buffer.

The SDK also publishes the reserved boolean `agent/statusAgent` for overall service health. The host application provides health reports through a private handle. A separate publication path can report `false` when SQLite fails or stalls, while the live session and network remain available.

Python 3.12 or newer is required. The reference environment is Ubuntu 24.04. The SDK implements the Sentinelia OpenAPI 1.0.0 contract and is distributed under the [MIT license](LICENSE).

## Install and read agent state

From this directory, install into a virtual environment. Replace `python` with the path to the intended Python 3.12 or newer interpreter when needed.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install .
```

Supply `ATTACUS_URL`, `ATTACUS_GUID` and `ATTACUS_SECRET` through the process environment. `ATTACUS_URL` is the HTTPS installation URL and may include a prefix path. `ATTACUS_GUID` and `ATTACUS_SECRET` belong to a provisioned machine agent.

```sh
python examples/read_state.py
```

The example starts the client, fetches `/me`, prints the agent GUID and life state, and closes the client. A client that should remain active calls `await client.wait()` after startup and calls `await client.close()` during shutdown. `authentication_failure` reports whether startup stopped at an administrative or credential refusal.

- [Integration reference](docs/integration.md) covers client lifetime, DDNS and telemetry examples.
- [Operations](docs/operations.md) covers deadlines, persistence, errors and recovery.
- [Verification](docs/verification.md) maps the contract to local tests and identifies the scope of the live check.

## Development

The tests use disposable SQLite databases, HTTP and HTTPS loopback, synthetic credentials, and OpenSSL to generate short-lived test certificates. Run them with both `127.0.0.1` and `::1` available.

```sh
python -m pip install '.[test]'
python -m unittest discover -s tests -v
```

The [development roadmap](roadmap-python.md) records the independent Python project's stages and the C# reference used to guide them.
