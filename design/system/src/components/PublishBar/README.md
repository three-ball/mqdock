Thanh gửi message ở đáy Workspace. Kiểm allowlist ngay khi gõ topic và nói rõ pattern nào cho phép hoặc chặn. Thử sửa topic thành `orders/x`.

- Kiểm ở trình duyệt chỉ để báo sớm. Server luôn kiểm lại và là nơi quyết định.
- Topic MQTT khi publish không được chứa `+` hoặc `#`.
- Connection read-only thì khóa nút và ghi ai đổi được. Viewer thấy một dòng giải thích thay cho thanh này.
- Mỗi lần publish ghi audit: kích thước và hash, không lưu payload.
