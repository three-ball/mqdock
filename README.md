# mqdock

[![CI](https://github.com/three-ball/mqdock/actions/workflows/ci.yml/badge.svg)](https://github.com/three-ball/mqdock/actions/workflows/ci.yml)

A self-hosted web client for MQTT, Kafka and Redis pub/sub. Your team opens one page to publish and watch messages, and to follow one message as it moves from broker to broker.

> **Early development.** The web UI and the command line work for MQTT 5, MQTT 3.1.1, Kafka and Redis (one server, not Cluster or Sentinel). Single sign-on is not built yet (see the roadmap).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workspace-dark.png">
  <img src="docs/images/workspace-light.png" alt="The mqdock workspace: an MQTT topic and a Kafka topic side by side on one time line, one device ID followed from the first to the second, and the details of the selected message">
</picture>

## What it does

- **One time line.** Watch up to eight MQTT topics, Kafka topics and Redis channels side by side. Order the columns by hand or by the way a message travelled.
- **Follow a message.** Search for an ID to see where it appeared and when, then make a test flow from that path.
- **Publish** from the browser or from saved templates, only to the topics a connection allows.
- **Test the path.** Flows publish a message and say what must arrive in MQTT, Kafka or Redis, and how fast.
- **Read Protobuf.** Upload `.proto` files to see payloads as JSON, including a message packed inside another one.
- **Share with a team.** Saved sources and views, three roles, an audit log, and broker connections stored encrypted.

## Quick start

You need Docker with Compose. From a clone of this repository:

```bash
docker compose -f docker-compose.demo.yml up -d --build web
```

The first run downloads the images and builds mqdock, which takes a few minutes. It starts EMQX and Kafka, with a rule that forwards device telemetry from MQTT to Kafka, and the web UI. Add the first user, choosing a password of 10 characters or more:

```bash
docker compose -f docker-compose.demo.yml exec web mqdock user create admin -role admin
```

Open <http://localhost:8080> and sign in. Then:

1. **Add source**: connection `emqx`, topic filter `test/device/+/telemetry`.
2. **Add source**: connection `kafka`, topic `device.telemetry`.
3. **Publish**: connection `emqx`, topic `test/device/aa01/telemetry`, any payload.
4. Type `aa01` in the search box to follow it from MQTT to Kafka.

The same demo runs [a sample test](examples/telemetry.yaml) from the command line: publish to EMQX, expect the message in Kafka within 2 seconds, and expect the Redis key that says the device was seen. Paste the same file under **Flows** to run it in the browser.

```bash
docker compose -f docker-compose.demo.yml run --rm mqdock
```

```
flow telemetry-emqx-to-kafka  run x7k2m9qpfr4d
  ok    send      publish  3.6 ms
  ok    in_kafka  expect   15.7 ms
PASSED  (2 steps, 29ms)
```

Watch the Kafka topic until Ctrl+C:

```bash
docker compose -f docker-compose.demo.yml run --rm mqdock tail kafka device.telemetry
```

Stop the demo and delete its data, users included:

```bash
docker compose -f docker-compose.demo.yml down -v
```

The ports are open on your machine only: web 8080, MQTT 1883, Kafka 29092, Redis 26379, EMQX dashboard 18083. If one is taken, set `DEMO_WEB_PORT`, `DEMO_MQTT_PORT`, `DEMO_KAFKA_PORT`, `DEMO_REDIS_PORT` or `DEMO_EMQX_UI_PORT`. The demo brokers have no passwords or TLS, so don't reuse its settings in production.

## Run the web UI

Images are published to `ghcr.io/three-ball/mqdock` for `linux/amd64`. The tag `main` follows the main branch; `sha-<commit>` stays on one build.

```bash
docker run -d --name mqdock -p 127.0.0.1:8080:8080 \
  -v "$PWD:/work:ro" -v mqdock-data:/data ghcr.io/three-ball/mqdock:main serve
docker exec -it mqdock mqdock user create admin -role admin
```

`serve` reads `connections.yaml` from the current directory. Users and the audit log are kept in the `mqdock-data` volume, unless PostgreSQL is set up (below).

| Variable | Meaning |
|---|---|
| `MQDOCK_LISTEN_ADDR` | Address of the UI. The binary listens on `127.0.0.1:8080`; the image on `0.0.0.0:8080`, so publish the port as you want it reached |
| `MQDOCK_DATA_DIR` | Directory of the database (`/data` in the image) |
| `MQDOCK_CONFIG` | Path of `connections.yaml` |
| `MQDOCK_DB_HOST`, `MQDOCK_DB_USER`, `MQDOCK_DB_PASS`, `MQDOCK_DB_NAME` | Keep the data in PostgreSQL (below) |
| `MQDOCK_VAR_*` | `{{env.NAME}}` in a template or a flow reads `MQDOCK_VAR_NAME`, and nothing else. Every editor can read these, so put no secret in them |
| `MQDOCK_RUN_RETENTION` | How long the history of flow runs is kept (default `30d`) |
| `ALL_PROXY`, `NO_PROXY` | A `socks5://` or `http://` proxy for MQTT connections, and the hosts that skip it. `HTTP_PROXY` and `HTTPS_PROXY` do not apply |
| `MQDOCK_MASTER_KEY_FILE` | Key that encrypts connections saved in the UI (below) |
| `MQDOCK_CONNECTION_HOST_ALLOWLIST` | Where saved connections may point: host names, globs or CIDR blocks, separated by commas. Empty allows any |
| `MQDOCK_ADMIN_USER`, `MQDOCK_ADMIN_PASSWORD_FILE` | Create the first admin at start, on an empty database |
| `MQDOCK_TLS_CERT_FILE`, `MQDOCK_TLS_KEY_FILE` | Serve HTTPS |
| `MQDOCK_SECURE_COOKIE` | Set it behind a reverse proxy that ends TLS. The proxy must pass the `Host` header through |

### PostgreSQL

By default everything mqdock keeps is in one SQLite file in the data directory. Set all four of these and it uses PostgreSQL 16 or later instead, and needs no volume:

```bash
MQDOCK_DB_HOST=db.example:5432          # the port may be left out
MQDOCK_DB_USER=mqdock
MQDOCK_DB_PASS=...                      # from your secret store
MQDOCK_DB_NAME=mqdock
```

The database must exist, and the user must be able to create tables in it (being its owner is enough). mqdock creates and upgrades the tables when it starts, and `mqdock user create` and `rotate-key` follow the same variables. If only some are set, or the server cannot be reached, mqdock exits; it does not fall back to SQLite. TLS follows `PGSSLMODE`, which by default is `prefer`: encrypted when the server offers it, without checking its certificate.

- **Run one mqdock per database.** Live views and running flows are held in the process.
- Nothing is copied from SQLite: an instance moved to PostgreSQL starts empty.
- The master key is still a file, and is still needed for saved connections.

### Connections made in the UI

Admins can add brokers on the Connections screen once the server has a master key, 32 random bytes in base64:

```bash
(umask 077; head -c 32 /dev/urandom | base64 > master.key)
```

Point `MQDOCK_MASTER_KEY_FILE` at it. Passwords, certificates and client keys are stored encrypted and are never sent back to the browser. **Keep a copy of the key apart from the database**: without it the saved connections cannot be read, and anyone who has both can read their secrets. To change the key, stop the server and run `mqdock rotate-key -new-key-file new.key` with `MQDOCK_MASTER_KEY_FILE` still set to the old one.

The key file must be readable by the user mqdock runs as, which is UID 65532 in the image.

### Protobuf

On the **Schemas** screen, editors upload `.proto` files, then give a connection and topic pattern a message type. A `bytes` field that holds a second message can be named too. The live view and flows run in the UI then work on the decoded JSON; the bytes themselves are not changed. `mqdock run` does not decode, and publishing from JSON to Protobuf is not built yet.

### Templates and flows

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/flow-dark.png">
  <img src="docs/images/flow-light.png" alt="A flow that passed: a message published to EMQX, found in Kafka, and a Redis key that appeared, with the time between each">
</picture>

Editors save payloads under **Templates** and tests under **Flows**. A flow is the same YAML that `mqdock run` reads, with two differences on the server: `payload_file` is refused, and a step may name a saved payload with `template:`. **Export YAML** writes the template into the file, so that the command line can run it. Up to two runs per user at a time, five minutes at most. `/metrics` has counts of runs and open broker clients, in the Prometheus format, without a sign-in.

Roles are `viewer` (watch), `editor` (also publish, run flows, save templates) and `admin` (also users, audit log and connection tests). Sign-ins and publishes go to the audit log, which keeps the size and hash of a payload, never the payload. Ten failed sign-ins lock a username for 15 minutes. Only an admin can change a password.

## Use it with your brokers

```
mqdock run <flow.yaml>              run a test; exit status 1 if a step fails
mqdock pub <connection> <topic>     publish one message
mqdock tail <connection> <topic>    print messages until Ctrl+C
```

`-h` after a command lists its flags. Each command reads `connections.yaml` from the current directory, or the file given with `-config` or `MQDOCK_CONFIG`. Without Go, use the image, in the directory that holds your files:

```bash
docker run --rm -v "$PWD:/work:ro" ghcr.io/three-ball/mqdock:main run flow.yaml
```

Inside the container, `localhost` is the container itself. For a broker on your own machine, add `--network host` (Linux).

### connections.yaml

```yaml
connections:
  - name: emqx-staging
    kind: mqtt
    url: mqtts://broker.example:8883       # mqtt:// for no TLS
    mqtt_version: "5"                      # or "3.1.1"
    username: tester
    password: { env: EMQX_PASSWORD }       # or { file: path }; never the password itself
    tls:                                   # leave out to use the system CA certificates
      ca_file: ca.crt
      cert_file: client.crt                # both, for mutual TLS
      key_file: client.key
    mode: read-write                       # default read-only
    publish_allowlist: ["test/#"]          # MQTT topic filters

  - name: kafka-staging
    kind: kafka
    brokers: [kafka-1.example:9093, kafka-2.example:9093]
    sasl:
      mechanism: scram-sha-512             # or plain, scram-sha-256
      username: tester
      password: { env: KAFKA_PASSWORD }
    tls: {}                                # TLS with the system CA certificates
    mode: read-write
    publish_allowlist: ["test.*"]          # globs

  - name: redis-staging
    kind: redis
    url: rediss://redis.example:6380       # redis:// for no TLS; add /2 for database 2
    username: tester                       # leave out for a password alone
    password: { env: REDIS_PASSWORD }
    mode: read-only
```

With `ca_file` (or a CA certificate pasted in the UI), an MQTT or Redis server certificate that has no subject alternative name is accepted by its common name, as mosquitto does. Kafka requires the name in the certificate.

Publishing is refused unless the connection is `read-write` and the topic is in its `publish_allowlist`. mqdock reads Kafka without a consumer group and leaves no MQTT session behind. On Redis, `PUBLISH` is the only command it sends that changes anything; reading a key uses `TYPE`, `PTTL`, `GETRANGE` and `HSCAN`, and shows strings and hashes, cut at 1 MiB. Anyone who may read a connection may read any of its keys, so give mqdock a Redis user limited to what your team may see.

### Test flows

A flow publishes messages and says what must arrive. mqdock subscribes first, then publishes.

```yaml
name: telemetry-emqx-to-kafka
vars:
  mac: "{{random_mac}}"                    # fresh in every run, so tests don't mix
steps:
  - id: send
    publish:
      conn: emqx-staging
      topic: test/device/{{mac}}/telemetry
      payload: '{"rssi": -51}'             # or payload_file
  - id: in_kafka
    expect:
      conn: kafka-staging
      topic: telemetry
      match: { key: "{{mac}}" }            # which message is ours: key, header, jsonpath
      assert:                              # what it must hold: exists, equals, regex
        - { jsonpath: $.rssi, equals: -51 }
      within: 2s
  - id: last_seen
    expect:
      conn: redis-staging
      key: device:{{mac}}:last_seen        # a Redis key that must appear, in place of topic
      within: 3s
timeout: 30s
```

- Steps are `publish`, `expect` or `wait`. An `expect` belongs to the `publish` above it; `after: <step id>` makes a step wait for an earlier one.
- A `key` is asked for every 100 ms. `assert` applies to the value of a string.
- Variables: `{{run_id}}`, `{{uuid}}`, `{{now}}`, `{{random_mac}}`, `{{env.NAME}}`, and your own under `vars`.
- JSONPath covers `$`, `.name`, `[0]` and `["name"]`.
- A flow file can read local files and environment variables, so run only flows you trust.

In CI, use `-o junit` or `-o json`:

```bash
mqdock run flow.yaml -o junit > report.xml
```

Reports copy at most 4 KiB of a message, and the JUnit one none, though a failed `assert` quotes the value it rejected.

## Roadmap

| Version | Contents |
|---|---|
| v0.1 | Command line: publish and watch on MQTT 5, MQTT 3.1.1 and Kafka; run MQTT to Kafka tests |
| v0.2 | Web UI, local users, roles, audit log |
| **v0.3** (this code) | Tests in the UI with history, Redis, connections added in the UI and stored encrypted |
| v0.5 | Single sign-on (OIDC), load mode. Protobuf decoding is in already |
| v1.0 | Read EMQX rules and draw the message path from them |

## Build from source

You need Go 1.21 or later. It downloads the version named in `go.mod` when needed.

```bash
go build ./cmd/mqdock
```

The web UI is built separately and needs Node 24. Do this first to include it in the binary:

```bash
cd web && npm ci && npm run build && cd ..
```

With the demo brokers running, the same sample test from your machine:

```bash
./mqdock run examples/telemetry.yaml -config examples/connections.yaml
```

Unit tests need no broker. The tests against real brokers run when `MQDOCK_TEST_CONFIG` names a `connections.yaml`, and are skipped otherwise.

```bash
go test ./...
```

## Documents

- [Architecture](docs/architecture.md)

The colours, sizes and fonts of the UI are in `design/tokens.json`. After a change, run `python3 design/build.py`.

## License

mqdock is licensed under [Apache 2.0](LICENSE). The bundled Reddit Sans and Reddit Mono fonts use the [SIL Open Font License](design/fonts/). The demo downloads EMQX, which has its own [license](https://github.com/emqx/emqx/blob/master/LICENSE).
