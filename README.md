# mqdock

A self-hosted web client for MQTT, Kafka and Redis. Your team opens one page to publish and watch messages on all three, and to follow one message as it moves from broker to broker.

> **Early development.** Today mqdock is a command line: it publishes and watches messages on Kafka and MQTT, and tests a message path between them. The web UI is not built yet, so the screenshots show its design.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workspace-dark.png">
  <img src="docs/images/workspace-light.png" alt="Design of the mqdock workspace: messages from MQTT, Kafka and Redis in one table, with lines linking the rows that belong to the same device">
</picture>

## Quick start

You need Docker with Compose. From a clone of this repository:

```bash
docker compose -f docker-compose.demo.yml run --rm --build mqdock
```

The first run downloads the images and builds mqdock, which takes a few minutes. It starts EMQX and Kafka, with a rule that forwards device telemetry from MQTT to Kafka, then runs [the sample test](examples/telemetry.yaml): publish to EMQX and expect the message in Kafka within 2 seconds.

```
flow telemetry-emqx-to-kafka  run x7k2m9qpfr4d
  ok    send      publish  3.6 ms
  ok    in_kafka  expect   15.7 ms
PASSED  (2 steps, 29ms)
```

Watch the Kafka topic until Ctrl+C:

```bash
docker compose -f docker-compose.demo.yml run --rm mqdock tail kafka cpe.telemetry
```

Publish from a second terminal, and the first one shows the message:

```bash
docker compose -f docker-compose.demo.yml run --rm mqdock pub emqx test/device/aa01/telemetry -m '{"rssi":-51}'
```

Stop the demo and delete its data:

```bash
docker compose -f docker-compose.demo.yml down -v
```

The ports are open on your machine only: MQTT 1883, Kafka 29092, EMQX dashboard 18083. If one is taken, set `DEMO_MQTT_PORT`, `DEMO_KAFKA_PORT` or `DEMO_EMQX_UI_PORT`. The demo has no passwords or TLS, so don't reuse its settings in production.

## Use it with your brokers

```
mqdock run <flow.yaml>              run a test; exit status 1 if a step fails
mqdock pub <connection> <topic>     publish one message
mqdock tail <connection> <topic>    print messages until Ctrl+C
```

`-h` after a command lists its flags. Each command reads `connections.yaml` from the current directory, or the file given with `-config` or `MQDOCK_CONFIG`. Without Go, use the image that the quick start built, in the directory that holds your files:

```bash
docker run --rm -v "$PWD:/work:ro" mqdock:dev run flow.yaml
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
```

Publishing is refused unless the connection is `read-write` and the topic is in its `publish_allowlist`. mqdock reads Kafka without a consumer group and leaves no MQTT session behind.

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
timeout: 30s
```

- Steps are `publish`, `expect` or `wait`. An `expect` belongs to the `publish` above it; `after: <step id>` makes a step wait for an earlier one.
- Variables: `{{run_id}}`, `{{uuid}}`, `{{now}}`, `{{random_mac}}`, `{{env.NAME}}`, and your own under `vars`.
- JSONPath covers `$`, `.name`, `[0]` and `["name"]`.
- A flow file can read local files and environment variables, so run only flows you trust.

In CI, use `-o junit` or `-o json`:

```bash
mqdock run flow.yaml -o junit > report.xml
```

Reports copy at most 4 KiB of a message, and the JUnit one none, though a failed `assert` quotes the value it rejected.

## What it will do

- **Watch several brokers at once.** Messages from MQTT, Kafka and Redis share one live table. Pick a key, such as a device ID, to see its path across brokers.
- **Stay out of the way.** It reads Kafka without a consumer group and never commits offsets. It leaves no MQTT session behind.
- **Prevent accidental writes.** Every connection starts read-only. To publish, you list the topics that are allowed, and the server checks each message.
- **Test a message path.** Describe it in YAML: publish here, expect a message there within 2 seconds. Run it from the UI or in CI.
- **Work for a team.** Viewer, editor and admin roles, optional single sign-on, and an audit log that never stores payloads.

## Roadmap

| Version | Contents |
|---|---|
| **v0.1** (this code) | Command line only: publish and watch on MQTT 5, MQTT 3.1.1 and Kafka; run MQTT to Kafka tests |
| v0.2 | Web UI, local users, roles, audit log |
| v0.3 | Tests in the UI with history, Redis, encrypted connections |
| v0.5 | Single sign-on (OIDC), Protobuf decoding, load mode |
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

## See the UI design

The clickable mockup is one HTML file with made-up data. Build it with Python 3, then open `design/mockup.html` in a browser:

```bash
python3 design/build.py
```

## Documents

These are in Vietnamese for now:

- [Requirements](docs/requirements.md)
- [High-level design](docs/hld.md)
- [v0.1 plan](docs/v0.1-plan.md)
- [UI plan](docs/ui-plan.md)

## License

mqdock is licensed under [Apache 2.0](LICENSE). The bundled Reddit Sans and Reddit Mono fonts use the [SIL Open Font License](design/fonts/). The demo downloads EMQX, which has its own [license](https://github.com/emqx/emqx/blob/master/LICENSE).
