# Viết lại bằng React

Các component ở đây là bản tham khảo để xem và so. Bản thật viết bằng React, TypeScript, Vite, TanStack Query và TanStack Router.

## Dùng lại được ngay

- `tokens.json`: xuất ra biến CSS, không viết mã màu trực tiếp trong component.
- `components/bundle.css`: toàn bộ class `mq-*`.
- Hàm `circuit()` trong `components/bundle.js`: chỉ dùng DOM và SVG, bọc lại trong một `useEffect`.

## Thứ tự nên làm

1. `SideNav`, khung trang, theme sáng/tối, đăng nhập.
2. `DataTable`, `Panel`, `Input`, rồi màn Connections. Màn này là CRUD thường, hợp để làm quen TanStack Query.
3. `MessageTable` với một nguồn qua SSE. Đây là phần khó nhất.
4. Nhiều nguồn, Follow, `CircuitFlow`.
5. `PublishBar`, Templates.
6. Flows, Users, Audit.

## Điểm khó

| Việc | Cách làm |
| --- | --- |
| 5 nguồn x 5.000 message | Virtual scroll. Giữ message ngoài React state, gom cập nhật theo khung hình |
| Thứ tự giữa các nguồn | Chèn theo giờ mqdock nhận. Message tới trễ phải vào đúng chỗ, không nhảy vị trí cuộn |
| Tự cuộn | Chỉ khi đang ở cuối bảng. Cuộn lên thì dừng và đếm message mới |
| Tạm dừng | Dừng vẽ, vẫn nhận vào buffer và đếm |
| SSE | Một kết nối cho cả tab, chia message theo `tail_id`. Không mở một `EventSource` cho mỗi nguồn: trình duyệt chỉ cho khoảng 6 kết nối mỗi host |
| SSE đứt | Tự nối lại với `Last-Event-ID`. Nhận `dropped` hoặc phải mở stream mới thì chèn vạch ngắt |
| Payload lạ | Luôn render dạng chữ. Không dùng `dangerouslySetInnerHTML` |

## Mockup chưa làm

- Dữ liệu đứng yên, chưa có luồng message thật. "Resume (128 waiting)" và "24 new messages" là số giả.
- Tab chưa đổi được bằng phím mũi tên.
- Bộ lọc thời gian ở Audit và filter theo key của Kafka.
- Form publish chỉ nhận một header.
