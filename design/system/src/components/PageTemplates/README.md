Payload hay dùng, lưu để gửi lại hoặc dùng trong flow. Danh sách bên trái, trình sửa và bản xem trước bên phải.

- Biến: `{{uuid}}`, `{{now}}`, `{{run_id}}`, `{{random_mac}}`, `{{env.NAME}}`. Bản xem trước cập nhật khi gõ.
- `{{env.NAME}}` chỉ đọc biến `MQDOCK_VAR_NAME` trên server. Mọi editor đọc được, nên không đặt secret vào đó.
- "Use in Publish" mở Workspace với payload đã điền.
- Xóa phải xác nhận và nhắc rằng flow đang dùng template sẽ hỏng.

**API** (theo HLD, chưa có code)
- `GET /api/templates`: viewer. Tạo, sửa, xóa: editor
