Thêm nguồn trong panel phải, bảng vẫn chạy bên cạnh. Form đổi theo connection đã chọn.

- **MQTT:** topic filter có `+` và `#`, QoS.
- **Kafka:** topic, bắt đầu từ Latest, Earliest, Offset hoặc Timestamp. Ghi rõ "Reads without a consumer group and never commits offsets".
- **Redis:** channel hoặc pattern. Tab "Read a key" trả về type, TTL và giá trị.
- Mọi loại đều có ô "Only show messages containing".
- Connection đang lỗi thì nêu lỗi và khóa nút thêm.

**API** (theo HLD, chưa có code)
- `GET /api/connections`, `POST /api/streams/{id}/tails`: viewer
- `GET /api/connections/{name}/keys/{key}`: viewer, hoặc role tối thiểu của connection
