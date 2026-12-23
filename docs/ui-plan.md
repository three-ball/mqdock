# UI plan · mqdock

Dựa trên [requirements.md](requirements.md) và [hld.md](hld.md). Chốt với user ngày 2026-12-22: việc chính là xem nhiều nguồn cạnh nhau, làm đủ màn hình v1, giao diện tiếng Anh, chỉ desktop (từ 1280px).

Sản phẩm của đợt này là mockup HTML bấm được, dữ liệu giả. User duyệt xong thì tự viết lại bằng React.

## 0. Giao diện đã chốt (2026-12-22)

- Hướng nhìn: **Stream**, biểu đồ luồng nằm trên bảng. Kiểu nét: **Circuit** (làn song song, góc bo).
- Màu: **Graphite**, toàn xám, một màu nhấn cho message đang theo. Có sáng và tối, theo hệ điều hành, có nút đổi.
- Quy tắc chi tiết: [DESIGN.md](../DESIGN.md). Mockup: [design/mockup.html](../design/mockup.html) (một file, **đã duyệt 2026-12-22**).
- Font: **Reddit Sans** và **Reddit Mono**, đóng gói kèm (user chốt 2026-12-22).
- Design system trên web: https://claude.ai/artifact/82Ws8MExkNtwrWczetDhrS

## 1. Ý chính

Workspace là **một bảng chung trục thời gian**: mỗi hàng là một message, mỗi cột là một nguồn (MQTT topic, Kafka topic, Redis channel). Message tới trước nằm trên, tới sau nằm dưới, bất kể broker nào. Nhìn ngang là biết message đã đi tới đâu, nhìn dọc là biết mất bao lâu.

Chọn một giá trị (key, MAC, correlation id) rồi bấm **Follow**: mọi message chứa giá trị đó sáng lên ở mọi cột, kèm thời gian giữa các chặng. Đây là việc mà MQTTX, Kafka UI và `redis-cli` mở cạnh nhau không làm được.

## 2. Điều hướng

Thanh bên trái cố định, 2 nhóm:

| Mục | Role thấy được |
|---|---|
| Workspace, Flows, Templates | mọi role |
| Connections | mọi role (sửa: admin) |
| Users, Audit | admin |

Cuối thanh bên là tên user, role và Sign out. Mục mà role không được dùng thì ẩn hẳn, không hiện mờ.

## 3. Màn hình

### 3.1 Workspace (màn chính)

| Vùng | Nội dung |
|---|---|
| Thanh trên | Ô Follow, ẩn/hiện message không khớp, Pause/Resume, Clear, Add source |
| Đầu cột | Loại broker, connection, topic, nhãn read-only hoặc read-write, tốc độ msg/s, menu (filter, đổi vị trí đọc, đóng) |
| Bảng | Cột giờ (ms) và tối đa 5 cột nguồn |
| Panel phải | Chi tiết message đang chọn: metadata, headers, payload JSON/Text/Hex, nút Follow this value, Publish a copy, Save as template |
| Panel phải (Publish) | Mở bằng nút Publish hoặc `P`: connection, topic, QoS/retain hoặc key/partition, headers từng cặp key, value (bấm "Add header" để thêm), payload, chọn template. Dùng chung chỗ với panel chi tiết |

Hành vi:

- Đang ở cuối bảng thì tự cuộn. User cuộn lên thì dừng cuộn, hiện nút "N new messages".
- Pause chỉ dừng hiển thị, buffer vẫn nhận. Nói rõ điều đó trên nút Resume: "Resume (128 waiting)".
- Đủ 5 nguồn thì nút Add source tắt và ghi lý do.
- Phím tắt: `/` tới ô Follow, `↑ ↓` chọn message, `Space` pause, `P` mở publish, `Esc` đóng panel.

### 3.2 Add source

Panel (không phải modal): chọn connection, rồi form theo loại broker.

- MQTT: topic filter (có `+`, `#`), QoS.
- Kafka: topic, bắt đầu từ latest / earliest / offset / timestamp, filter theo key hoặc nội dung. Có dòng ghi "Reads without a consumer group".
- Redis: channel hoặc pattern. Tab riêng để đọc một key (TYPE, TTL, giá trị).

### 3.3 Publish

- Kiểm allowlist ngay khi gõ topic. Không khớp thì tắt nút, ghi rõ pattern được phép.
- Connection read-only: form khóa, ghi lý do và ai đổi được.
- Gửi xong: message hiện thành hàng trong bảng (nếu đang mở nguồn đó), kèm nút Follow.

### 3.4 Các màn còn lại

| Màn | Nội dung chính |
|---|---|
| Sign in | Username/password, nút SSO khi có OIDC. Lỗi chung chung, trạng thái bị khóa tạm |
| Flows | Danh sách flow, kết quả lần chạy cuối, p50 |
| Flow detail | Các step theo thứ tự (publish, expect), nút Run, kết quả từng step với latency và lý do fail, tab YAML, lịch sử run |
| Templates | Danh sách và trình sửa payload, biến dùng được |
| Connections | Bảng: loại, nguồn (file/ui), mode, allowlist, trạng thái. Form thêm/sửa, secret chỉ ghi, nút Test connection |
| Users | Bảng user, role, nguồn (local/OIDC), khóa, thêm user |
| Audit | Bảng chỉ đọc: thời gian, user, hành động, đích, kích thước, hash. Filter theo user, hành động, thời gian |

## 4. Trạng thái phải vẽ

| Trạng thái | Cách hiện |
|---|---|
| Workspace trống (lần đầu) | Hướng dẫn thêm nguồn đầu tiên, gợi ý bộ 3 nguồn hay dùng |
| Đã nối, chưa có message | "Listening since 14:02:11" trong cột đó |
| Mất kết nối | Đầu cột báo lỗi, bảng chèn vạch ngắt tại thời điểm mất, ghi "messages may be missing" |
| Buffer đầy | "Dropped 1,204 oldest messages" ở đầu bảng |
| Payload quá 1 MiB | Hiện phần đầu và kích thước thật |
| Payload không phải JSON | Tự chuyển sang Text hoặc Hex |
| Publish bị chặn | Nêu rule nào chặn |
| Flow fail | Step nào, chờ bao lâu, nhận được gì gần nhất |

## 5. Thành phần dùng chung

Button (primary, secondary, danger), input, select, tabs, bảng có sort, badge mode (read-only/read-write), nhãn broker, trạng thái kết nối, panel phải, ngăn dưới, thông báo trong dòng, khối mã JSON. Modal chỉ dùng để xác nhận xóa.

## 6. Yêu cầu chung

- Tối ưu từ 1440px, dùng được từ 1280px. Dưới 1024px báo cần màn hình rộng hơn.
- Contrast WCAG AA, dùng được hết bằng bàn phím, focus rõ. Trạng thái không chỉ dựa vào màu.
- Motion chỉ để báo thay đổi trạng thái, 150–250 ms, tôn trọng `prefers-reduced-motion`.
- Bảng dùng virtual scroll khi viết React (5 nguồn x 5.000 message).

## 7. Điểm khó cần để ý

- **Một nguồn quá nhanh** (100 msg/s) sẽ đẩy các cột khác trôi mất. Cách xử lý: khi Follow thì ẩn message không khớp, và mỗi cột có filter riêng.
- **Thứ tự giữa các broker** dựa trên lúc mqdock nhận được message, không phải giờ của broker. Header cột giờ ghi rõ "received".
