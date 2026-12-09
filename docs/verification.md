# Verification scope

The test suite runs on Python 3.12 and Ubuntu 24.04 without a live account. Use `python -m unittest discover -s tests -v` after installing the package with its `test` extra. The pinned [OpenAPI fixture](../tests/fixtures/openapi.yaml) comes from Attacus.SDK 1.0.2, commit `8726fbafcaa226db5538ac69de7af7a9d822c82a`. The SHA-256 is checked by the suite.

| Operation or property | Local evidence |
| --- | --- |
| `POST login` | Real loopback login, UUIDv7, no Bearer, exact replay, mismatched GUID and request ID, refusal and resume |
| `GET configuracion` | Ordered startup, revision context passed on heartbeat, temporary failure with `Retry-After`, preservation of control deadlines |
| `POST heartbeat` | Accepted sequence, mismatched acknowledgement, process identity, real IPv4 and IPv6 HTTPS, certificate rejection, blocked body, fallback and retry status handling |
| `POST session/refresh` | Monotonic deadline, token rotation, incorrect previous session, exact replay after committed response loss, re-login after expiry |
| `GET me` | Credentials omitted, large exact sequence, optional fields, foreign session rejection, no extra heartbeat, cancellation during shutdown |
| `GET ddns` | Empty and multiple pages, opaque cursor transfer, cycle detection, exact uint64 versions |
| `POST ddns/{concessionId}/intenciones` | All request variants, `200` and `202`, stale version, durable server-side replay simulated before a connection loss |
| `POST telemetria` | All value types and numeric limits, catalog, exact replay after reopening, partial acceptance, permanent rejection, malformed results and explicit recovery |
| SQLite and local ownership | Priority and FIFO, identity lock, capacity accounting, child process termination inside preparation and confirmation, and continuing heartbeat during a blocked SQLite commit |

The live smoke test on provisioned Sentinelia credentials confirmed login, effective configuration, one acknowledged heartbeat, `/me` and read-only DDNS listing from the installed 0.1.0 wheel. That check did not exercise live renewal, external IPv6 reachability, DNS changes or live telemetry ingestion. The separate local evidence covers those protocol paths where a test can simulate the server. Windows database migration and the generic queue remain outside this release.

## Live verification omitted from public distribution

Account-specific integration logs, real infrastructure names, campaign results and historical hashes have been removed from this public candidate. Local regression coverage and its scope appear above.

## SQLite failure injection in 0.2.1

Local tests cover a real `SQLITE_FULL` using `max_page_count`, `SQLITE_READONLY` on an idle buffer, `SQLITE_BUSY` and recovery after a writer releases the lock, migration without losing a prepared batch, and a blocked owner thread. They verify that a healthy application report cannot clear a latched storage fault.

On Linux, build the opt-in interposer with a C compiler and run both modes from the SDK source directory with the test dependencies installed.

```sh
attacus_fault_build=$(mktemp -d)
cc -Wall -Wextra -Werror -shared -fPIC -o "$attacus_fault_build/fault.so" \
    tests/fixtures/sqlite_wal_fault.c -ldl
for attacus_fault_mode in eio stall; do
    env LD_PRELOAD="$attacus_fault_build/fault.so" ATTACUS_FAULT_MODE="$attacus_fault_mode" \
        PYTHONPATH=src python tests/sqlite_wal_fault.py -v
done
```

The interposer affects only the WAL sync call on the test's disposable database. The first run returns `EIO` to SQLite and verifies `SQLITE_IOERR_FSYNC` (1034). The second holds the sync call past its deadline. In each run the loopback server receives `true` followed by `false`, and the SDK completes `/me` and another heartbeat. In stall mode the sync is still held during those requests. Releasing the injected fault leaves health latched until verified reopen. This exercise uses a real SQLite commit and simulated syscall behavior. [SQLite extended I/O codes](https://sqlite.org/rescode.html#ioerr_fsync)
