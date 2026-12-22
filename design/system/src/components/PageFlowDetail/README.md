Chi tiết một flow: hình Circuit, các bước, YAML và lịch sử chạy. Bản mẫu mở sẵn một flow hỏng để thấy cách báo lỗi.

- Bước hỏng nêu đã đợi bao lâu và thứ gì đã tới gần nhất.
- Broker không nhận được message có viền `error` và chữ "Never arrived".
- Run flow cập nhật từng bước khi chạy. Viewer xem được nhưng không chạy được.
- YAML sửa ngay tại chỗ. Export YAML để đưa vào Git hoặc chạy bằng CLI, không bao giờ chứa secret.

**API** (theo HLD, chưa có code)
- `POST /api/flows/{id}/runs`: editor. Tiến độ đi qua stream SSE của tab
- `GET /api/runs/{id}`: viewer. Message của connection không có quyền đọc bị ẩn, chỉ còn trạng thái và độ trễ
