# HLD · mqdock

Dựa trên [requirements.md](requirements.md) bản 2026-12-22. Khi requirement đổi thì sửa file này theo.

Trạng thái: **đã duyệt 2026-12-22**.

Đã có trong code (v0.2): `serve`, user local, role, audit, connection từ file, stream SSE, publish, web UI (Workspace, Connections, Users, Audit). Có thêm trong v0.3: connection tạo trên UI, mã hóa bằng master key, `rotate-key` (package `internal/registry`, `internal/secret`; secret của một dòng gắn với tên và cấu hình của dòng đó, đổi địa chỉ hay TLS phải nhập lại mật khẩu và client key; không lưu `key_version`). Flow và template trên UI đã có (`internal/library`, `internal/runner`, `/metrics`): UI hỏi `GET /api/runs/{id}` mỗi 500 ms khi run đang chạy, không đi qua stream SSE như mục 5 và 6 mô tả; run khi đang chạy bị hủy thì ghi `cancelled`, `/metrics` chỉ có số run, thời lượng, run đang chạy và client broker đang mở. Redis đã có (một server, chưa Cluster/Sentinel): driver tự ping và tự subscribe lại, không dựa vào việc nối lại ngầm của go-redis; API đọc key là `GET /api/connections/{name}/key?key=` (key nằm ở query vì key hay có `/`); step `expect` với `key` chờ key xuất hiện, không cần `exists`. Chưa có: OIDC. Các mục bên dưới mô tả thiết kế đầy đủ, gồm cả phần chưa làm.

## 1. Tổng quan

Một binary Go chạy hai chế độ:

- `serve`: HTTP server phục vụ web UI (React, nhúng bằng `embed.FS`) và REST/SSE API.
- `run <flow.yaml>`: chạy flow từ CLI, không cần server và không cần DB. Dùng cho CI.

Trọng tâm là MQ client (D8). Flow là module mở rộng dùng lại driver của client.

Hai chế độ dùng chung một core: `broker` (driver), `flow` (engine), `policy` (kiểm tra quyền ghi).

```mermaid
flowchart LR
  subgraph Browser
    UI[React UI]
  end
  subgraph Container["mqdock container"]
    API[HTTP API<br/>REST + SSE]
    AUTH[auth<br/>local + OIDC, session, CSRF]
    POL[policy<br/>role, mode, allowlist]
    CONN[connection registry<br/>file + UI-encrypted]
    CLI[client service<br/>produce / consume / tail]
    ENG[flow engine]
    DRV[broker drivers<br/>kafka · mqtt · redis]
    AUD[audit]
    DB[(SQLite<br/>/data)]
  end
  CIrun[CI: mqdock run] --> ENG
  UI --> API --> AUTH --> POL
  POL --> CLI --> DRV
  POL --> ENG --> DRV
  CONN --> DRV
  CLI --> AUD
  ENG --> AUD
  AUD --> DB
  CONN --> DB
  ENG --> DB
  DRV --> EMQX[(EMQX / MQTT)]
  DRV --> KAFKA[(Kafka)]
  DRV --> REDIS[(Redis)]
```

## 2. Package Go

| Package | Việc |
|---|---|
| `cmd/mqdock` | Entry, subcommand `serve`, `run`, `pub`, `tail`, `user create`, `rotate-key`, `healthcheck`, `version` |
| `internal/config` | Đọc YAML/env, connection nguồn `file`, kiểm tra config lúc khởi động |
| `internal/broker` | Interface driver và 3 driver `kafka`, `mqtt`, `redis` |
| `internal/policy` | Hai hàm, client và flow đều đi qua đây. `CanWrite(user, conn, topic)`: kiểm role, mode, allowlist. `CanRead(user, conn)`: kiểm role với `min_role_read`. Chế độ `run` (CLI) không có user nên bỏ qua kiểm role, vẫn kiểm mode và allowlist |
| `internal/flow` | Parse YAML, render template, engine chạy step, matcher, kết quả |
| `internal/client` | Stream của từng tab, live tail, ring buffer, giới hạn subscription theo user |
| `internal/auth` | Password argon2id, session, OIDC, CSRF, rate limit login |
| `internal/secret` | AES-256-GCM với master key, rotate key |
| `internal/store` | SQLite (migration, repository) |
| `internal/audit` | Ghi audit chỉ thêm |
| `internal/server` | Router, handler, SSE |
| `web/` | Source React. Build xong được nhúng vào binary |

## 3. Driver interface

Giữ nhỏ, chỉ đủ cho client và flow:

```go
type Header struct { Key string; Value []byte } // Kafka cho phép trùng tên và giá trị nhị phân

type Message struct {
    Topic      string    // Kafka topic, MQTT topic, Redis channel
    Key        []byte    // Kafka key; rỗng với MQTT/Redis
    Value      []byte
    Headers    []Header  // Kafka headers, MQTT 5 user properties; rỗng với MQTT 3.1.1
    Partition  int32; Offset int64 // chỉ Kafka
    QoS        byte; Retained bool // chỉ MQTT
    ContentType string; CorrelationData []byte // chỉ MQTT 5
    BrokerTime time.Time // giờ broker ghi, rỗng nếu không có
    ReceivedAt time.Time // giờ mqdock nhận; UI sắp xếp và tính latency theo giờ này
}

type Status int // Ready, Disconnected, Reconnected

// Mỗi Event có đúng một trong hai: Message, hoặc State.
type Event struct { Message *Message; State *StateChange }
type StateChange struct { Status Status; Err error; At time.Time }

type Selector struct {
    Topic        string // topic, topic filter, channel hoặc pattern
    From         From   // chỉ Kafka: latest, earliest, offset, timestamp
    SkipRetained bool   // chỉ MQTT; flow luôn bật
}

type Driver interface {
    Publish(ctx context.Context, m Message, opt PublishOpts) error
    // Lỗi trả về ngay là lỗi không thử lại được (sai mật khẩu, topic không có).
    // Event đầu tiên luôn là Ready. Channel đóng khi ctx hết.
    Subscribe(ctx context.Context, sel Selector) (<-chan Event, error)
    Close() error
}

// Chỉ Redis có, flow dùng để assert key.
type KeyReader interface { ReadKey(ctx context.Context, key string) (KeyValue, error) }
```

Quy tắc chung:

- `Ready` nghĩa là message publish sau thời điểm này chắc chắn không bị lỡ. Flow engine chờ event này rồi mới publish.
- `Disconnected` và `Reconnected` đi cùng channel với message, nên UI chèn vạch ngắt đúng thứ tự.
- **Mỗi lần `Subscribe` mở một client riêng tới broker**, đóng khi context hết. Publish dùng một client chung cho mỗi connection.
  - Đóng nguồn của người này không ảnh hưởng nguồn của người khác, và không cần đếm ai đang dùng filter nào.
  - Người mở sau vẫn nhận đủ message retained.
  - Đổi lại broker có thêm kết nối: tối đa 5 mỗi user, cộng mỗi `expect` đang chạy một kết nối.

Theo từng driver:

- **Kafka (franz-go)**:
  - Subscribe bằng `ConsumePartitions` trực tiếp, không join group, không commit offset.
  - Vị trí bắt đầu: latest, earliest, offset, hoặc timestamp (`ListOffsetsAfterMilli`).
  - `Ready` khi đã đổi vị trí bắt đầu của mọi partition thành offset cụ thể. Partition thêm sau đó không được đọc tới khi subscribe lại.
  - franz-go tự nối lại và không báo lỗi tạm thời ra ngoài. Mỗi subscription `Ping` cluster 2 giây một lần: không node nào trả lời thì báo `Disconnected`, trả lời lại thì báo `Reconnected`. Mất 1 trong nhiều node không báo gì vì vẫn đọc được. (Đã thử với Kafka 3 node; cách dùng hook `HookBrokerDisconnect` bị bỏ.)
  - Publish trả về ngay khi context hết hạn. Record đang gửi dở có thể vẫn tới broker (producer idempotent không hủy được), lỗi trả về ghi rõ điều đó.
  - Hỗ trợ SASL PLAIN/SCRAM và TLS.
- **MQTT, hai phiên bản**:
  - Connection có trường `mqtt_version: "5" | "3.1.1"`, mặc định `"5"`. Broker từ chối phiên bản thì báo lỗi và gợi ý đổi. mqdock không tự hạ phiên bản, để người dùng luôn biết mình đang chạy bản nào.
  - Mỗi phiên bản một thư viện, nằm sau cùng interface `Driver`. Client và flow không cần biết khác biệt.

  | | MQTT 5 | MQTT 3.1.1 |
  |---|---|---|
  | Thư viện | `autopaho` trong `paho.golang` | `paho.mqtt.golang`, `SetProtocolVersion(4)` |
  | Không để lại session | `CleanStart=true`, session expiry 0 | `CleanSession=true` |
  | Trạng thái | `OnConnectionUp`, `OnConnectionDownWithError` | `OnConnectHandler`, `ConnectionLostHandler` |
  | `SkipRetained` | Retain Handling = 2, broker không gửi | Broker vẫn gửi; driver bỏ message có cờ retain |
  | User properties, content type, correlation data | Có | Không có. Publish kèm các trường này thì báo lỗi, không lặng lẽ bỏ |

  - Client ID là `mqdock-<rand>`, không để lại session bền trên broker.
  - `Ready` khi nhận SUBACK không có mã lỗi. Cả hai thư viện tự nối lại; driver subscribe lại trong callback kết nối.
  - Subscribe ở QoS 2, để message đến đúng QoS lúc publish.
  - Publish QoS 0 là gửi rồi quên: kết nối vừa đứt mà thư viện chưa biết thì vẫn báo thành công. Muốn chắc broker đã nhận thì dùng QoS 1 hoặc 2.
  - TLS: URL `mqtts://`. Không có khối `tls` thì dùng CA của hệ thống; `ca_file` cho CA riêng, `cert_file` + `key_file` cho mTLS.
  - Integration test chạy cùng một bộ test cho cả hai phiên bản, trên mọi connection khai trong `MQDOCK_TEST_CONFIG`.
- **Redis (go-redis)**:
  - Pub/sub dùng `SUBSCRIBE`/`PSUBSCRIBE`. `Ready` khi nhận xác nhận subscribe.
  - go-redis tự nối lại và subscribe lại. Trạng thái lấy từ lỗi nhận và từ xác nhận subscribe lần sau.
  - `ReadKey` dùng `TYPE` rồi đến lệnh đọc tương ứng.
  - Lệnh ghi duy nhất là `PUBLISH`.

## 4. Flow engine

### 4.1 Định dạng

Ví dụ chạy bằng CLI:

```yaml
name: telemetry-emqx-to-kafka
vars:
  mac: "{{random_mac}}"
steps:
  - id: send
    publish: { conn: emqx-staging, topic: "test/device/{{mac}}/telemetry", payload_file: fixtures/telemetry.json, qos: 1 }
  - id: in_kafka
    expect:
      conn: kafka-staging
      topic: cpe.telemetry
      match: { key: "{{mac}}" }               # hoặc header / jsonpath
      assert: [ { jsonpath: "$.rssi", exists: true } ]
      within: 2s
  - id: last_seen
    expect: { conn: redis-staging, key: "device:{{mac}}:last_seen", within: 3s }
timeout: 30s
```

Quy tắc định dạng (flow mẫu: [`examples/telemetry.yaml`](../examples/telemetry.yaml)):

- Mỗi step có `id` và đúng một trong `publish`, `expect`, `wait`. `after` chỉ trỏ tới step đứng trước.
- `match` chọn message của mình: `key`, `header: {tên: giá trị}`, `jsonpath: {đường_dẫn: giá trị}`. Mọi điều kiện đều phải đúng.
- `assert` là danh sách, mỗi mục có đúng một trong `exists`, `equals`, `regex`, áp lên `jsonpath`, `header`, hoặc cả payload nếu không ghi gì.
- JSONPath chỉ gồm `$`, `.tên`, `[0]`, `["tên"]`. Chưa có wildcard, filter, `..`.
- So sánh có phân biệt kiểu: `"1"` khác `1`; `1` bằng `1.0`.
- Biến có sẵn: `{{run_id}}`, `{{uuid}}`, `{{now}}`, `{{random_mac}}`, `{{env.X}}`. Muốn dùng cùng một giá trị ở nhiều step thì đặt trong `vars`, vì mỗi lần viết `{{uuid}}` hay `{{random_mac}}` sinh một giá trị mới.
- `payload_file` là text thì cũng được điền biến; file nhị phân gửi nguyên.
- `timeout` mặc định 60s. `within` bỏ trống thì chờ tới hết `timeout`.
- Biến lạ, thiếu file, regex hay JSONPath sai đều báo lỗi ngay khi nạp, trước khi publish.

Biến và file, khác nhau giữa hai chế độ:

| | CLI (`run`) | Server (`serve`) |
|---|---|---|
| `payload_file` | Được, đường dẫn tính từ thư mục chứa file flow | **Bị từ chối** lúc lưu và lúc chạy. Dùng `payload` hoặc `template` |
| `{{env.X}}` | Đọc biến `X` | Chỉ đọc biến `MQDOCK_VAR_X`. Không có thì báo lỗi |

Trên server, người viết flow không phải người quản lý máy chủ. Nếu cho đọc file hay biến tùy ý, một editor có thể lấy master key hoặc mật khẩu admin rồi publish ra topic. Giá trị `MQDOCK_VAR_*` thì mọi editor đọc được, nên không đặt secret vào đó. Template cũng theo quy tắc này, kể cả khi xem trước.

### 4.2 Chạy một flow

```mermaid
sequenceDiagram
  participant U as User / CI
  participant E as Flow engine
  participant P as policy
  participant K as Kafka driver
  participant M as MQTT driver
  participant R as Redis driver
  U->>E: run(flow, vars)
  E->>E: render template, sinh run_id
  E->>P: CanWrite mọi publish, CanRead mọi expect
  P-->>E: ok / denied (dừng trước khi publish)
  par mở mọi expect trước
    E->>K: Subscribe(cpe.telemetry, from=latest)
    E->>R: (chuẩn bị poll key)
  end
  K-->>E: event Ready
  E->>M: Publish(test/device/<mac>/telemetry), t0
  K-->>E: message key=<mac>, t1
  E->>E: match + assert, latency = t1 - t0
  loop mỗi 100ms tới within
    E->>R: ReadKey(device:<mac>:last_seen)
  end
  E-->>U: kết quả từng step, exit code
```

Các điểm then chốt:

1. **Subscribe trước, publish sau** (F-FLOW-4). Engine chờ event `Ready` của mọi `expect` rồi mới publish (nghĩa của `Ready` theo từng broker ở mục 3).
2. **Latency** tính bằng đồng hồ của tool (`t1 - t0`), không dùng timestamp của broker. Như vậy không bị lệch đồng hồ giữa các máy, nhưng có cộng thêm thời gian đường mạng tới tool. Step đọc key Redis poll mỗi 100 ms nên latency có thể dư tới khoảng 100 ms.
3. **Match theo dữ liệu riêng của run** (`run_id`, MAC ngẫu nhiên). Topic dùng chung với traffic thật vẫn lọc đúng message của mình. Flow bật `SkipRetained`, để message retained cũ trên MQTT không làm step đạt nhầm.
4. Step `expect` mặc định chạy song song sau mỗi `publish`. Muốn tuần tự thì dùng `after: <step_id>`.
5. Hủy: hết `timeout` hoặc user bấm hủy thì cancel context, mọi subscription đóng theo.
6. Chuẩn bị cho chạy định kỳ (D9, sau v1): engine nhận `context` và `Runner` interface, không phụ thuộc HTTP request. Scheduler sau này chỉ cần gọi engine với user hệ thống, rồi ghi `runs` như khi chạy tay.

Quy tắc engine (chốt khi viết v0.1):

- Trước khi đụng tới broker: kiểm connection, quyền, và `match` mà giao thức không đáp ứng được (key trên MQTT, header trên 3.1.1). Sai thì không publish gì.
- Một `expect` subscribe lỗi thì cả flow dừng, không publish.
- `expect` chỉ tính message đến sau lần publish đầu tiên của run. Latency tính từ lần publish gần nhất đứng trên nó mà đã gửi trước khi message đến.
- Đồng hồ `within` bắt đầu từ step `publish` đứng ngay trên `expect`; nếu có `after` thì từ lúc step đó đạt.
- Message đầu tiên khớp `match` quyết định kết quả; `assert` sai thì fail ngay, không chờ message khác.
- Publish lỗi thì các step publish và wait sau đó bị bỏ qua, `expect` của publish đó cũng vậy. Step có `after` trỏ tới step không đạt thì bị bỏ qua.
- Mất kết nối khi đang chờ thì step fail, kèm giờ bị đứt.
- MQTT không ghi `qos` thì publish QoS 1.

### 4.3 Kết quả

`RunResult { run_id, flow, started_at, duration, status, steps[] { id, status, latency_ms, matched_message (rút gọn), error } }`. Ở chế độ `serve`, kết quả lưu SQLite. Ở `run`, kết quả in ra text, JSON hoặc JUnit XML (`-o`); exit code 0 khi mọi step đạt, 1 khi có step fail hoặc bị bỏ qua, 2 khi gõ sai lệnh. Payload trong báo cáo cắt còn 4 KiB; JUnit không chứa payload, nhưng thông báo lỗi của `assert` vẫn trích giá trị bị sai (tối đa 120 ký tự).

Xem lại kết quả trên server:

- `matched_message` có dữ liệu của connection, nên API kiểm `CanRead` với connection của từng step **lúc xem**, theo quyền hiện tại. Không đủ quyền thì chỉ thấy trạng thái và latency, không thấy message và nội dung lỗi.
- Connection đã bị xóa thì chỉ admin xem được phần đó.
- Phần message lưu lại tối đa 4 KiB. Run cũ hơn `MQDOCK_RUN_RETENTION` (mặc định 30 ngày) bị xóa hằng ngày.

## 5. Client service (live tail)

Mỗi tab trình duyệt mở **một** kết nối SSE, gọi là stream. Mọi nguồn và tiến độ run của tab đó đi chung stream này. Lý do: với HTTP/1.1 trình duyệt chỉ mở khoảng 6 kết nối mỗi host, nên một SSE cho mỗi nguồn sẽ làm treo các request khác.

```mermaid
sequenceDiagram
  participant B as Browser
  participant S as server
  participant C as client service
  participant D as driver
  B->>S: POST /api/streams
  S-->>B: stream_id
  B->>S: GET /api/streams/{id}/events (SSE, một cho cả tab)
  B->>S: POST /api/streams/{id}/tails {conn, topic, from}
  S->>C: policy.CanRead, giới hạn 5 tail mỗi user
  C->>D: Subscribe
  S-->>B: tail_id
  D-->>C: Event (message hoặc state)
  C->>C: ring buffer 5.000 mỗi stream, cắt payload còn 1 MiB
  C-->>B: message | state | dropped, kèm tail_id
  B->>S: DELETE /api/streams/{id}/tails/{tail_id}
  S->>C: ctx cancel, đóng client broker
```

- Stream gắn với user tạo ra nó. User khác dùng `stream_id` đó thì nhận 404.
- Mỗi event có `id` tăng dần. Đứt mạng thì trình duyệt nối lại với `Last-Event-ID`, server gửi tiếp phần còn trong ring buffer. Phần đã bị bỏ thì báo bằng event `dropped`.
- Mất SSE quá 30 giây thì đóng stream và mọi tail của nó.
- Giới hạn 5 tail tính theo user, cộng mọi tab.
- Quyền bị thu hồi giữa chừng (đổi role, đổi `min_role_read`, khóa user, hết session) thì đóng các tail liên quan ngay.
- Buffer là một ring cho cả stream: tối đa 5.000 event hoặc 32 MiB (5.000 payload lớn sẽ không vừa bộ nhớ). Event: `message`, `state` (`ready`, `disconnected`, `reconnected`, `closed`), `dropped` (kèm lại state hiện tại của các tail) và `end` khi server đóng stream.
- Server gửi payload dạng text hoặc base64, trình duyệt tự decode JSON, text, hex.
- Mỗi user tối đa 10 stream.
- Mở nhiều tab cùng lúc vẫn có thể chạm giới hạn 6 kết nối của HTTP/1.1. README khuyến nghị đặt sau reverse proxy có HTTP/2.

Publish từ UI đi qua `POST /api/connections/{name}/publish`, rồi `policy.CanWrite`, driver và audit.

## 6. API (tóm tắt)

| Method | Path | Role |
|---|---|---|
| POST | `/api/auth/login`, `/api/auth/logout`; GET `/api/auth/oidc/*` | public |
| GET | `/api/connections`, `/api/connections/{name}` (secret ẩn) | viewer; bỏ qua connection không đủ `min_role_read` |
| POST/PUT/DELETE | `/api/connections` (chỉ nguồn `ui`) | admin |
| POST | `/api/connections/{name}/test` | admin |
| POST | `/api/connections/{name}/publish` | editor |
| POST | `/api/streams`; GET `/api/streams/{id}/events` (SSE); DELETE `/api/streams/{id}` | viewer, đúng chủ stream |
| POST | `/api/streams/{id}/tails`; DELETE `/api/streams/{id}/tails/{tail_id}` | viewer + `CanRead` |
| GET | `/api/connections/{name}/keys/{key}` (Redis) | viewer + `CanRead` |
| CRUD | `/api/flows`, `/api/templates` | editor (đọc: viewer) |
| POST | `/api/flows/{id}/runs` {stream_id}: tiến độ đi qua stream của tab | editor + `CanWrite` và `CanRead` theo từng step |
| GET | `/api/runs`, `/api/runs/{id}` | viewer; nội dung message theo `CanRead` từng step |
| GET, POST | `/api/users`; PATCH `/api/users/{id}` (role, mật khẩu, khóa; không xóa user) | admin |
| GET | `/api/audit` | admin |
| GET | `/healthz`, `/metrics` | không auth, có thể bind cổng riêng |

## 7. Dữ liệu (SQLite)

```mermaid
erDiagram
  users ||--o{ sessions : has
  users ||--o{ audit_log : writes
  users ||--o{ flows : owns
  flows ||--o{ runs : has
  runs ||--o{ run_steps : has
  connections {
    text name PK
    text kind "kafka|mqtt|redis"
    text source "file|ui"
    text mode "read-only|read-write"
    text publish_allowlist "JSON array glob"
    text min_role_read "viewer|editor"
    text config_json "không chứa secret, có mqtt_version"
    blob secret_enc "AES-GCM, chỉ source=ui"
    int key_version
  }
  users { int id PK
    text username
    text password_hash "argon2id, rỗng nếu OIDC"
    text role
    text oidc_subject }
  sessions { text id PK
    int user_id
    datetime expires_at }
  flows { int id PK
    text name
    text yaml
    int owner_id
    datetime updated_at }
  runs { text id PK
    int flow_id
    int user_id
    text status
    datetime started_at
    int duration_ms }
  run_steps { text run_id
    text step_id
    text conn_name "để kiểm CanRead lúc xem"
    text status
    int latency_ms
    text error
    text matched_preview "tối đa 4 KiB" }
  audit_log { int id PK
    datetime at
    int user_id
    text action
    text target
    text detail_json "không có payload, chỉ hash + size" }
  templates { int id PK
    text name
    text kind
    text body }
```

Connection nguồn `file` không lưu DB. Lúc khởi động chúng được đọc từ config và ghép vào registry trong bộ nhớ. Trùng tên giữa nguồn `file` và nguồn `ui` thì không cho khởi động.

## 8. Bảo mật trong luồng request

```mermaid
flowchart LR
  R[request] --> O{Origin khớp<br/>+ X-MQDOCK-CSRF?}
  O -- không --> X1[403]
  O -- có --> S{session hợp lệ?}
  S -- không --> X2[401]
  S -- có --> RB{role đủ?}
  RB -- không --> X3[403]
  RB -- có --> W{lệnh ghi?}
  W -- không --> RD{có connection<br/>và CanRead?}
  RD -- không đủ quyền --> X5[404]
  RD -- đủ, hoặc không liên quan --> H[handler]
  W -- có --> PC{conn read-write<br/>+ topic khớp allowlist?}
  PC -- không --> X4[403 + audit denied]
  PC -- có --> H2[handler + audit]
```

- CSRF chỉ kiểm với method đổi dữ liệu. Riêng SSE là GET nên kiểm session cookie và `SameSite=Strict`.
- Master key đọc một lần lúc khởi động, giữ trong bộ nhớ, không log. `rotate-key` mã hóa lại mọi `secret_enc` trong một transaction.
- Flow export và `GET /api/connections` không bao giờ trả secret.

## 9. Triển khai

```mermaid
flowchart LR
  subgraph Host / k8s
    P[reverse proxy TLS<br/>tùy chọn] --> BF[mqdock<br/>:8080, non-root]
    BF --- V[(volume /data<br/>SQLite)]
    SEC[[secret: MQDOCK_MASTER_KEY_FILE<br/>MQDOCK_ADMIN_PASSWORD_FILE<br/>connections.yaml]] --> BF
  end
  BF --> B1[(EMQX)]
  BF --> B2[(Kafka)]
  BF --> B3[(Redis)]
```

- Image: build multi-stage (node build UI, rồi go build, rồi distroless), chạy UID non-root, có `HEALTHCHECK` gọi `mqdock healthcheck` (distroless không có shell hay curl).
- Biến môi trường chính: `MQDOCK_LISTEN_ADDR` (binary mặc định `127.0.0.1:8080`; image đặt sẵn `0.0.0.0:8080`, vì bind loopback trong container thì host không vào được. Compose mẫu publish `127.0.0.1:8080:8080` để chỉ mở trên host), `MQDOCK_DATA_DIR`, `MQDOCK_CONFIG`, `MQDOCK_MASTER_KEY_FILE`, `MQDOCK_ADMIN_USER`, `MQDOCK_ADMIN_PASSWORD_FILE`, `MQDOCK_OIDC_*`, `MQDOCK_CONNECTION_HOST_ALLOWLIST`, `MQDOCK_RUN_RETENTION`, `MQDOCK_VAR_*` (biến cho flow và template).
- Một replica. SQLite không chạy được nhiều replica. Nếu cần HA thì phải chuyển sang Postgres (xem M1).
- Image đặt `MQDOCK_DATA_DIR=/data`; thư mục này thuộc user non-root nên volume mới gắn vào ghi được.
- `docker-compose.demo.yml`: EMQX (rule engine → Kafka bridge cấu hình sẵn), Kafka KRaft một node, service `web` (`serve`, volume `web-data`), và flow mẫu chạy bằng service `mqdock`. Không có mật khẩu mặc định: user đầu tiên tạo bằng `exec web mqdock user create`. Redis thêm vào khi có driver.

## 10. Failure mode

| Tình huống | Hành vi |
|---|---|
| Broker không kết nối được lúc chạy flow | Step fail với lỗi kết nối, không đợi hết `within` |
| Message tới trước khi subscribe xong | Không xảy ra vì engine chờ event `Ready` (4.2). Nếu vẫn lỡ thì fail timeout và ghi rõ trong report |
| Broker không hỗ trợ phiên bản MQTT đã chọn | Báo lỗi ngay, gợi ý đổi `mqtt_version`. Không tự hạ phiên bản |
| Kafka rebalance hay leader đổi | Không dùng group nên không có rebalance. franz-go tự tìm lại leader |
| Broker mất kết nối giữa chừng | Driver tự nối lại và gửi `Disconnected`, `Reconnected`. UI chèn vạch ngắt và ghi message có thể thiếu. Với MQTT và Redis, message trong lúc đứt bị mất hẳn. Kafka đọc tiếp từ offset cuối nên không mất. Flow đang chờ thì fail và ghi rõ broker đã đứt lúc nào |
| Trình duyệt mất SSE | Nối lại trong 30 giây thì nhận tiếp từ ring buffer. Lâu hơn thì UI mở stream mới và chèn vạch ngắt |
| Client chậm đọc live tail | Ring buffer bỏ message cũ, UI hiện "đã bỏ N message" |
| Tool restart giữa lúc run | Run bị đánh dấu `aborted` lúc khởi động lại. Không chạy lại (publish không idempotent) |
| Mất master key | Không giải mã được connection nguồn UI. Connection nguồn file vẫn chạy. README phải nhắc backup key |

## 11. Ngoài phạm vi HLD này

- Thiết kế UI chi tiết: đã duyệt, xem [ui-plan.md](ui-plan.md).
- Chế độ load (v0.5) và đọc rule EMQX (v1.0). Sẽ có HLD bổ sung.
- Postgres và HA.
