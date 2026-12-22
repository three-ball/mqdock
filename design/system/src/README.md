mqdock là web client tự host để cả team xem và gửi message trên MQTT, Kafka và Redis cùng một chỗ. Giao diện có một nhiệm vụ chính: cho thấy một message đã đi qua những broker nào và mất bao lâu.

Dữ liệu trong mọi bản mẫu là giả. Không dùng dữ liệu thật của công ty, khách hàng hay thiết bị.

## Nguyên tắc

- **Một màu, một nghĩa.** Giao diện toàn xám. `accent` chỉ dành cho message đang theo, kết quả thành công và viền focus. Nút và menu không dùng màu nhấn.
- **Bằng chứng trước, hình sau.** Chỉ vẽ làn giữa hai nguồn khi có key xuất hiện ở cả hai. mqdock suy ra liên kết từ key, không biết đường đi thật.
- **Nói rõ khi thiếu dữ liệu.** Mất kết nối, bỏ bớt message cũ hay payload bị cắt đều phải hiện bằng chữ, đúng chỗ xảy ra.
- **An toàn khi ghi.** Connection mặc định `read-only`. Publish chỉ vào topic trong allowlist, và server là nơi quyết định.

## Chữ

- **Reddit Sans** cho giao diện, đậm 400 và 500. Chỉ logo dùng 600.
- **Reddit Mono** cho giờ, key, topic trong bảng, kích thước và payload.
- Hai font cùng một họ nên đứng cạnh nhau không lệch. Bản mono hẹp, vừa đủ hiện `14:02:11.042` trong cột giờ 112px. Cả hai có tiếng Việt, cần cho payload có dấu.
- Style: `title` cho tiêu đề trang và panel, `body` cho chữ thường, `label` cho nút và nhãn, `meta` cho chữ phụ, `data` cho số liệu trong bảng.
- Font đóng gói kèm (giấy phép OFL), không tải từ Google, vì mqdock có thể chạy trong mạng nội bộ.

## Màu

- Chữ `text` và `text-muted` đạt ít nhất 4.5:1 trên `bg`, `surface`, `fill` và `selected`, ở cả hai theme.
- Viền ô nhập dùng `control-border`, ít nhất 3:1. `border` và `divider` chỉ để trang trí.
- `error` luôn đi cùng chữ hoặc icon.
- Sáng hoặc tối theo hệ điều hành, có nút đổi.

## Bố cục

- Thanh trái `nav-w` nền `bg`. Nội dung nằm trong một tấm `surface` bo `radius-lg`, cách mép 8px.
- Mỗi màn: thanh trên `header-h`, vùng chính, panel phải khi cần. Workspace có thêm thanh publish ở đáy.
- Chi tiết và form mở ở panel phải để bảng vẫn thấy được. Hộp thoại chỉ dùng để xác nhận xóa.
- Bo góc lồng nhau: `radius-lg` cho khung, `radius-md` cho nút và ô nhập, `radius-sm` cho tag và tab.
- Gần như phẳng. Chỉ ô broker, nút nổi và hộp thoại có bóng.
- Thiết kế cho cửa sổ từ 1280px. Dưới 1024px hiện thông báo cần màn hình rộng hơn.

## Chuyển động

- Chỉ Circuit chuyển động liên tục, và có nút Pause.
- Hover và nhấn nút đổi trong 100–150 ms.
- Khi hệ điều hành bật giảm chuyển động, mọi thứ đứng yên ở trạng thái cuối.

## Câu chữ

Giao diện viết tiếng Anh, chỉ hoa chữ đầu câu.

| Trường hợp | Viết | Không viết |
| --- | --- | --- |
| Nút | Publish message | Submit |
| Lỗi | Connection timed out after 5 s. Check the address. | Something went wrong |
| Bị chặn | Blocked. Allowed: test/# | Permission denied |
| Đang đợi | Listening since 14:02:11 | No data |
| Tạm dừng | Resume (128 waiting) | Resume |

## Quyền

| Việc | viewer | editor | admin |
| --- | --- | --- | --- |
| Xem message, payload, flow, kết quả chạy | có | có | có |
| Publish, chạy flow, sửa flow và template | không | có | có |
| Sửa và test connection | không | không | có |
| Users, Audit | không | không | có |

Connection nhạy cảm có thể giấu với viewer. UI ẩn nút để đỡ nhầm; server mới là nơi kiểm quyền.

## Icon và logo

Icon nét 1,5px trên lưới 16px. Logo MQTT, Kafka, Redis lấy từ Simple Icons, một màu. mqdock chưa có logo riêng, tên viết thường bằng style `logo`.
