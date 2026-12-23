Panel publish dọc ở bên phải Workspace: connection, topic, tùy chọn theo broker, headers từng cặp key, value, template và payload. (Ảnh mockup còn vẽ ngăn ở đáy; app đã đổi sang panel dọc.)

**Thử:** sửa topic thành `orders/x` để thấy bị chặn. Để topic `test/...` rồi bấm Publish message: message mới chạy qua cả 3 broker và được theo ngay.

- MQTT có QoS và retain. Kafka có key và partition. Redis chỉ có payload.
- Biến trong template được điền ở lúc gửi.
- Gửi tới topic chưa mở làm nguồn thì báo "Add this topic as a source to see it here".

**API** (theo HLD, chưa có code)
- `POST /api/connections/{name}/publish`: editor. Server kiểm mode, allowlist, rồi ghi audit.
