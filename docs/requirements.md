# Requirements · mqdock

**Web client cho message queue** (MQTT/EMQX, Kafka, Redis), self-hosted bằng Docker, dùng chung trong team. Sản phẩm chính là client. **Flow** là tính năng mở rộng: test một message đi qua nhiều broker, ví dụ device publish lên EMQX, rule engine đẩy sang Kafka, worker ghi Redis.

Trạng thái: **draft, chốt ngày 2026-12-22**. Mục "Quyết định" là những gì user đã chọn. Mục "Mặc định của Claude" thì user sửa nếu không đồng ý.

## 1. Bài toán

- Debug một pipeline event-driven hiện phải mở nhiều tool: MQTTX cho MQTT, Kafka UI cho Kafka, `redis-cli` cho Redis, rồi tự nhìn timestamp để đoán message có tới nơi không.
- Chưa có cách khai báo "message vào ở A thì phải ra ở B trong X ms" thành một test chạy lại được, kể cả trong CI.
- App desktop đa nền tảng vướng ký code trên Windows và macOS. Deploy bằng Docker cạnh hạ tầng thì tránh được chuyện đó, và server nằm sẵn trong network của broker.

## 2. Phạm vi v1

| Có | Không (v1) |
|---|---|
| MQTT 3.1.1 / 5.0 (EMQX, Mosquitto...), Kafka, Redis | RabbitMQ, NATS, Pulsar và broker khác |
| Client: publish/produce, subscribe/consume, xem message | Admin: tạo/xóa topic, ACL, consumer group, cấu hình broker |
| Flow: khai báo, chạy, xem kết quả, lịch sử | Lên lịch chạy flow định kỳ và alert (sau v1, D9), Redis Streams (sau v1, D10) |
| Web UI và CLI cho CI, cùng một binary | App desktop |
| Một container, một replica | HA, nhiều replica |

## 3. Quyết định (user đã chọn)

| # | Chủ đề | Quyết định |
|---|---|---|
| D1 | Người dùng | Team nhỏ dùng chung một instance, có role và audit |
| D2 | Đăng nhập | Có sẵn user/password local. OIDC (Keycloak...) bật bằng config |
| D3 | Credential broker | Hai nguồn: khai trong file/env (GitOps, UI chỉ đọc) hoặc tạo trên UI và lưu mã hóa |
| D4 | An toàn khi ghi | Mỗi connection có mode `read-only` hoặc `read-write`, publish chỉ vào topic khớp allowlist, mọi publish đều ghi audit |
| D5 | Broker v1 | Chỉ EMQX/MQTT, Kafka, Redis |
| D6 | Client | Phải có, không chỉ có flow |
| D7 | Đóng gói | Docker image. Không làm app desktop |
| D8 | Định vị | Sản phẩm chính là MQ client. Flow là tính năng mở rộng, không phải trọng tâm |
| D9 | Chạy flow định kỳ | Có, sau v1 (synthetic monitoring, kèm alert). v1 chưa code, nhưng engine phải chạy nền được, không phụ thuộc request HTTP |
| D10 | Redis Streams | Sau v1. v1 chỉ có pub/sub và đọc key |
| D11 | Viewer | Được xem payload (consume, subscribe, message trong lịch sử run). Connection nào nhạy cảm thì admin không cấp cho viewer (xem F-CONN-6) |
| D12 | Tên | `mqdock` |
| D13 | Phiên bản MQTT | Hỗ trợ cả 5 và 3.1.1, chọn theo từng connection (user chốt 2026-12-22) |

## 4. Functional requirements

### 4.1 Connection

- F-CONN-1: Khai báo connection cho MQTT, Kafka, Redis: địa chỉ, TLS (CA, client cert cho mTLS), auth (username/password, Kafka SASL PLAIN/SCRAM).
- F-CONN-2: Nguồn `file` (từ config/env) thì UI chỉ đọc. Nguồn `ui` thì admin tạo, sửa, xóa được.
- F-CONN-3: Secret là trường chỉ ghi. API không bao giờ trả secret về, chỉ trả `"set": true`.
- F-CONN-4: Mỗi connection có `mode: read-only | read-write` và `publish_allowlist` (glob, ví dụ `test/#`, `test.*`). Server kiểm tra trước mọi lệnh ghi, kể cả lệnh từ flow.
- F-CONN-5: Nút "Test connection": kết nối, lấy metadata (Kafka), `PING` (Redis), CONNACK (MQTT), báo lỗi rõ ràng.
- F-CONN-6: Connection có tùy chọn `min_role_read` (mặc định `viewer`). Admin nâng lên `editor` với connection chứa dữ liệu nhạy cảm. Áp dụng cho mọi đường xem dữ liệu: danh sách connection, live tail, đọc key, flow và message trong lịch sử run.

### 4.2 Client

- F-CLI-1 Kafka:
  - Produce: key, value, header, partition (tùy chọn).
  - Consume: đọc từ latest, earliest, offset hoặc timestamp, có filter theo key hoặc nội dung.
  - **Không tạo consumer group, không commit offset.** Đọc bằng partition assignment trực tiếp, để không để lại dấu vết trên cluster dùng chung.
- F-CLI-2 MQTT:
  - Mỗi connection chọn MQTT 5 (mặc định) hoặc 3.1.1.
  - Publish: QoS 0/1/2, retain. MQTT 5 có thêm properties (user properties, content type, correlation data).
  - Subscribe: có wildcard `+` và `#`.
  - Client ID có prefix của tool kèm id ngẫu nhiên.
- F-CLI-3 Redis:
  - PUBLISH, SUBSCRIBE, PSUBSCRIBE.
  - Đọc key: GET, HGETALL, TTL, TYPE.
  - Không có lệnh xóa hay flush.
- F-CLI-4 Xem message:
  - Live tail qua SSE, hiện timestamp, partition/offset, topic, header, kích thước.
  - Decode theo JSON (pretty), text, hex.
  - Buffer có giới hạn, xem NF-4.
- F-CLI-5: Lưu payload mẫu dùng lại được (template), có biến như `{{uuid}}`, `{{now}}`, `{{env.X}}`. Trên server `{{env.X}}` chỉ đọc biến `MQDOCK_VAR_X`.

### 4.3 Flow

- F-FLOW-1: Flow là file YAML, gồm các step `publish`, `expect`, `wait`. Tạo được trên UI, import/export ra file để commit Git.
- F-FLOW-2 `expect`:
  - Chờ message trên một connection hoặc topic trong khoảng `within`.
  - Match theo key, header, JSONPath trên payload, hoặc biến lấy từ topic MQTT.
  - Assert thêm trên nội dung (bằng, regex, tồn tại).
  - Với Redis có thể assert key tồn tại hoặc có giá trị (poll).
- F-FLOW-3: Mỗi lần chạy sinh biến riêng (`{{run_id}}`, giá trị ngẫu nhiên), để message test không trùng với dữ liệu thật hay với lần chạy khác.
- F-FLOW-4: **Subscribe trước rồi mới publish.** Mọi `expect` mở subscription trước khi step `publish` đầu tiên chạy, để không lỡ message đến sớm.
- F-FLOW-5: Kết quả mỗi step gồm pass/fail, latency (từ lúc publish tới lúc match), message đã match, lý do fail (timeout, sai nội dung). Lưu lại thành lịch sử, mặc định giữ 30 ngày.
- F-FLOW-6 CLI:
  - `mqdock run flow.yaml --config ...` trả exit code 0 hoặc 1.
  - Output dạng text, JSON hoặc JUnit XML để gắn vào CI.

### 4.4 User, role, audit

- F-AUTH-1: User local, password hash bằng argon2id. Admin đầu tiên tạo từ env lúc khởi động lần đầu.
- F-AUTH-2: OIDC tùy chọn, map group hoặc role của IdP sang role của tool.
- F-AUTH-3: Role:

| Quyền | viewer | editor | admin |
|---|---|---|---|
| Xem connection, flow, lịch sử, consume/subscribe | ✓ | ✓ | ✓ |
| Publish, chạy flow (chỉ trên connection `read-write`) | | ✓ | ✓ |
| Tạo, sửa flow và template | | ✓ | ✓ |
| Quản lý connection, user, xem audit | | | ✓ |

- F-AUTH-4 Audit:
  - Ghi đăng nhập (thành công và thất bại), publish (connection, topic, kích thước, user), chạy flow, đổi connection, đổi user.
  - **Không ghi nội dung payload**, chỉ ghi hash và kích thước.
  - Audit chỉ được ghi thêm, không có API sửa hay xóa.

## 5. Non-functional requirements

- NF-1 Đóng gói:
  - Một binary Go có nhúng UI. Image distroless hoặc alpine, chạy non-root.
  - Có `docker-compose.demo.yml` gồm EMQX + Kafka + Redis + tool, dựng sẵn rule EMQX → Kafka.
- NF-2 Lưu trữ: SQLite trong volume (một replica). Xem mặc định M1.
- NF-3 Bảo mật: xem mục 6.
- NF-4 Giới hạn tài nguyên:
  - Live tail tối đa 5.000 message mỗi phiên (ring buffer).
  - Payload hiển thị tối đa 1 MiB.
  - Mỗi user tối đa 5 subscription cùng lúc.
  - Flow có timeout tổng, mặc định 60s.
- NF-5 Dọn dẹp:
  - Đóng tab hoặc hết session thì đóng subscription.
  - Shutdown thì đóng mọi client broker. Không để lại consumer group hay MQTT session bền.
- NF-6 Observability: endpoint `/metrics` (Prometheus) cho số run, pass/fail, latency, số client broker đang mở; `/healthz`.
- NF-7 Test:
  - Unit test cho engine flow và match.
  - Integration test chạy với compose demo trong CI của repo.

## 6. Bảo mật (chi tiết cho D2–D4)

1. **Bind** `127.0.0.1` mặc định khi chạy binary. Trong Docker thì tool nghe `0.0.0.0` bên trong container, còn compose mẫu chỉ publish ra `127.0.0.1` của host. Muốn mở ra ngoài phải đặt `LISTEN_ADDR` rõ ràng, và lúc khởi động log cảnh báo nếu đang chạy HTTP thường mà không có TLS.
2. **TLS**: khuyến nghị đặt sau reverse proxy. Tool cũng nhận cert/key qua env nếu muốn tự terminate TLS.
3. **Session**:
   - Cookie `HttpOnly`, `Secure` (khi có TLS), `SameSite=Strict`, hết hạn sau 12 giờ, rotate sau khi đăng nhập.
4. **CSRF**: mọi request đổi dữ liệu phải có header `Origin` khớp chính xác và custom header.
5. **Login**: rate limit theo IP và username, khóa tạm sau 10 lần sai, thông báo lỗi chung chung (không lộ user có tồn tại hay không).
6. **Mã hóa secret**:
   - Connection tạo trên UI được mã hóa AES-256-GCM bằng master key lấy từ env hoặc file secret (`MQDOCK_MASTER_KEY_FILE`).
   - Thiếu key thì tool chạy nhưng tắt chức năng tạo connection trên UI.
   - Có lệnh `rotate-key` để đổi master key.
7. **Secret không đi ra ngoài**: không trả về qua API, không log, không đưa vào export flow. Flow chỉ tham chiếu connection theo tên. Trên server, flow và template không đọc được file, và chỉ đọc được biến môi trường `MQDOCK_VAR_*`.
8. **Chặn ghi nhầm và xem nhầm**: allowlist, mode read-only và `min_role_read` kiểm tra ở server, không tin UI.
9. **Đề phòng SSRF**: chỉ admin được thêm connection (tool sẽ kết nối tới địa chỉ do người dùng nhập). Có tùy chọn `CONNECTION_HOST_ALLOWLIST`.
10. **README**: ghi rõ không public ra internet, và có checklist deploy.

## 7. Mặc định của Claude (user sửa nếu muốn)

| # | Mặc định | Lý do |
|---|---|---|
| M1 | SQLite, chưa hỗ trợ Postgres | Một container, đủ cho team nhỏ. Postgres khi cần HA |
| M2 | Backend: Go, `franz-go` (Kafka), `eclipse/paho.golang` (MQTT 5), `eclipse/paho.mqtt.golang` (MQTT 3.1.1), `go-redis` | Thuần Go, không cần CGO hay librdkafka |
| M3 | Frontend: React + TypeScript + Vite + TanStack Query/Router | Stack user đã quen. User tự viết UI để học |
| M4 | Realtime: SSE cho live tail và tiến độ run, một kết nối cho mỗi tab | Một chiều là đủ, đơn giản hơn WebSocket, đi qua proxy dễ |
| M5 | License Apache-2.0 | Phổ biến với tool hạ tầng |
| M6 | Protobuf decode và chế độ load để ở v0.5 | Giữ v0.1 nhỏ |

## 8. Câu hỏi mở

Không còn câu nào.

## 9. Mốc

| Version | Nội dung |
|---|---|
| v0.1 | Connection từ file, client Kafka + MQTT (produce/consume), flow MQTT → Kafka qua CLI, chưa có UI |
| v0.2 | Web UI cho client, user local, role, audit |
| v0.3 | Flow trên UI, lịch sử, Redis, connection tạo trên UI có mã hóa |
| v0.5 | OIDC, decode Protobuf, chế độ load (N msg/s, p99) |
| v1.0 | Đọc rule và bridge EMQX qua API, tự vẽ đường đi của message; docs; compose demo |
