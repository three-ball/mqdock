Danh sách broker, quyền đọc/ghi, topic được phép publish và trạng thái. Mở một hàng để xem hoặc sửa.

- **Hai nguồn.** "Config file" khai trong `connections.yaml` nên chỉ đọc trên UI. "mqdock" tạo trên UI, admin sửa được.
- **Access.** Mặc định `read-only`. Chọn `read-write` thì bắt buộc khai topic được phép.
- **MQTT version.** Chọn 5 (mặc định) hoặc 3.1.1. Broker từ chối thì báo lỗi, không tự đổi.
- **Secret chỉ ghi.** Ô mật khẩu hiện "Saved, enter to replace".
- **Who can read messages.** Connection nhạy cảm có thể giấu với viewer.
- Test báo thời gian kết nối, hoặc lỗi kèm việc cần kiểm.

**API** (theo HLD, chưa có code)
- `GET /api/connections`: viewer, không trả secret
- `POST`, `PUT`, `DELETE /api/connections`, `POST /api/connections/{name}/test`: admin
