Kafka mất kết nối trong lúc đang xem. Các nguồn khác vẫn chạy bình thường.

- Ô broker viền `error`, nhãn ghi "Disconnected, retrying in 4 s".
- Bảng chèn một vạch đúng thời điểm mất kết nối và nói message sau đó có thể thiếu.
- Lưu lượng nền tới broker đó ngừng vẽ. Đường của message đã đi qua trước khi mất kết nối vẫn giữ.

Các trạng thái khác chọn ở "Workspace state": chưa có nguồn, chưa có message, bị bỏ bớt message cũ, đang cuộn lên, payload quá lớn, payload không phải JSON.
