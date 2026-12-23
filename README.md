# mqdock

A self-hosted web client for MQTT, Kafka and Redis. Your team opens one page to publish and watch messages on all three, and to follow one message as it moves from broker to broker.

> **Early development.** Today mqdock is a command line that publishes and watches messages on Kafka and MQTT. The screenshots show the UI design, not a working app.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/workspace-dark.png">
  <img src="docs/images/workspace-light.png" alt="Design of the mqdock workspace: messages from MQTT, Kafka and Redis in one table, with lines linking the rows that belong to the same device">
</picture>

## What it will do

- **Watch several brokers at once.** Messages from MQTT, Kafka and Redis share one live table. Pick a key, such as a device ID, to see its path across brokers.
- **Stay out of the way.** It reads Kafka without a consumer group and never commits offsets. It leaves no MQTT session behind.
- **Prevent accidental writes.** Every connection starts read-only. To publish, you list the topics that are allowed, and the server checks each message.
- **Test a message path.** Describe it in YAML: publish here, expect a message there within 2 seconds. Run it from the UI or in CI.
- **Work for a team.** Viewer, editor and admin roles, optional single sign-on, and an audit log that never stores payloads.

## Roadmap

| Version | Contents |
|---|---|
| **v0.1** (in progress) | Command line only: publish and watch on MQTT 5, MQTT 3.1.1 and Kafka; run MQTT to Kafka tests |
| v0.2 | Web UI, local users, roles, audit log |
| v0.3 | Tests in the UI with history, Redis, encrypted connections |
| v0.5 | Single sign-on (OIDC), Protobuf decoding, load mode |
| v1.0 | Read EMQX rules and draw the message path from them |

## Try the demo brokers

You need Docker with Compose. This starts EMQX and Kafka, with a rule that forwards device telemetry from MQTT to Kafka:

```bash
docker compose -f docker-compose.demo.yml up -d --wait emqx
```

Publish a message to EMQX:

```bash
docker run --rm --network mqdock-demo_default eclipse-mosquitto:2 \
  mosquitto_pub -h emqx -t test/device/aa01/telemetry -m '{"rssi":-51}'
```

Read it back from Kafka:

```bash
docker compose -f docker-compose.demo.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic cpe.telemetry --from-beginning --max-messages 1 --formatter-property print.key=true
```

You should see the device ID and the payload:

```
aa01	{"rssi":-51}
```

Stop the demo and delete its data:

```bash
docker compose -f docker-compose.demo.yml down -v
```

The ports are open on your machine only: MQTT 1883, Kafka 29092, EMQX dashboard 18083. If one is taken, set `DEMO_MQTT_PORT`, `DEMO_KAFKA_PORT` or `DEMO_EMQX_UI_PORT`. The demo has no passwords or TLS, so don't reuse its settings in production.

## Publish and watch from the terminal

Start the demo brokers above, build mqdock (see below), and save this as `connections.yaml`:

```yaml
connections:
  - name: emqx
    kind: mqtt
    url: mqtt://localhost:1883
    mode: read-write          # connections are read-only unless you say so
    publish_allowlist: ["test/#"]
  - name: kafka
    kind: kafka
    brokers: [localhost:29092]
```

Watch the Kafka topic in one terminal, until Ctrl+C:

```bash
./mqdock tail kafka cpe.telemetry
```

Publish to EMQX from another:

```bash
./mqdock pub emqx test/device/aa01/telemetry -m '{"rssi":-51}'
```

The first terminal shows the message with the key `aa01`. `-h` on either command lists its flags. Passwords never go in the file: write `password: {env: NAME}` or `{file: PATH}`. See the [full example](internal/config/testdata/connections.yaml).

## Build from source

You need Go 1.21 or later. It downloads the version named in `go.mod` when needed.

```bash
go build ./cmd/mqdock
./mqdock version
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
