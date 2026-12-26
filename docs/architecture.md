# Architecture

One Go binary. `serve` runs the web UI (React, embedded) and its REST and server-sent events API, with SQLite in the data directory, or PostgreSQL when `MQDOCK_DB_*` names a server. `run`, `pub` and `tail` work from a terminal or CI and need neither.

## Packages

| Package | What it does |
|---|---|
| `cmd/mqdock` | Commands: `serve`, `run`, `pub`, `tail`, `user create`, `rotate-key`, `healthcheck`, `version` |
| `internal/broker` | The driver interface and its Kafka, MQTT and Redis drivers |
| `internal/policy` | Who may read and who may publish. The UI, the CLI and flows all go through it |
| `internal/config`, `internal/registry` | Connections from `connections.yaml`, and those made in the UI |
| `internal/secret` | AES-256-GCM with the master key |
| `internal/flow` | Flow files: parsing, variables, matching, the engine |
| `internal/runner`, `internal/library` | Runs on the server and their history; saved templates and flows |
| `internal/client` | The live stream of one browser tab |
| `internal/server`, `internal/auth`, `internal/audit`, `internal/store` | HTTP API, users and sessions, audit log, SQLite |
| `web/` | React source |

## Drivers

A driver publishes, subscribes and closes. A subscription reports `Ready`, `Disconnected` and `Reconnected` on the same channel as its messages. `Ready` means that nothing published afterwards is missed. Each subscription has its own broker client; publishing shares one per connection.

- **Kafka:** partitions are assigned directly. No consumer group, no committed offsets.
- **MQTT:** version 5 or 3.1.1 per connection, never downgraded silently. No persistent session.
- **Redis:** one server, not Cluster or Sentinel. `PUBLISH` is the only command that changes anything. The driver pings its subscription and resubscribes itself, so that an outage is reported.

## Flows

- The engine subscribes for every `expect` and waits for `Ready` before it publishes.
- Latency is measured by mqdock's clock, never the broker's. A Redis key is asked for every 100 ms.
- Permissions are checked for every step before anything is published.
- On the server a flow cannot read files, and `{{env.X}}` reads only `MQDOCK_VAR_X`: whoever writes a flow is not whoever runs the machine.
- A run does not depend on the request that started it. Two per user, eight in all, five minutes at most. A restart marks unfinished runs `aborted`; publishing is never repeated.

## Live stream

Each tab holds one server-sent events connection for all its sources, because browsers allow about six connections per host over HTTP/1.1. A reconnect within 30 seconds resumes from a ring buffer. Payloads are cut at 1 MiB, and a user may watch eight sources at once. Losing the right to read closes them. The team can save a source, or a view (the columns in their order); a view is listed only to those who may read all of it.

The screen for a flow run asks `GET /api/runs/{id}` every 500 ms instead.

## Security

- State-changing requests need a matching `Origin` and a custom header. Cookies are `HttpOnly` and `SameSite=Strict`.
- Publishing needs the editor role, a `read-write` connection and a topic in its allowlist. Every attempt is audited with the size and hash of the payload, not the payload.
- A connection a user may not read is not listed, and its stored run messages are hidden. This is checked against the permissions of the moment.
- Secrets of connections made in the UI are sealed with the master key and bound to the connection's name and settings. They are never sent back, and moving the address or changing TLS asks for them again.
- Only admins add connections. `MQDOCK_CONNECTION_HOST_ALLOWLIST` limits the hosts.
- `/healthz` and `/metrics` need no sign-in.

## Protobuf

Editors upload `.proto` files, then give a connection and topic pattern a message type, and may name `bytes` fields that hold a second message (a TR-369 record holds a `usp.Msg`). Files are compiled from memory, so an import cannot reach the disk. The server decodes what it receives, for the live view and for flows run in the UI; the bytes stay as they came, so Hex and "Publish a copy" are unchanged. `mqdock run` does not decode, and publishing from JSON to Protobuf is not built.

## Database

The same queries run on SQLite and PostgreSQL: parameters are written `$1`, which both take. The two schemas are separate lists of migrations (`internal/store`), and a change goes into both. `nocase` is SQLite's own and, on PostgreSQL, an ICU collation the first migration creates. Tests use PostgreSQL when `MQDOCK_TEST_POSTGRES` holds a `postgres://` URL.

## Not built

Single sign-on (OIDC), load tests, scheduled flows, Redis Streams and Cluster, and more than one replica.
