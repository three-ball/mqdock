Màn chính: tối đa 5 nguồn cạnh nhau, theo một message qua các broker. Bấm được thật, dữ liệu là giả.

**Thử:** bấm một hàng để theo key đó. Bấm "Only this message". Đổi "Workspace state" trên thanh xám để xem các trạng thái. Thanh xám không thuộc sản phẩm.

| Vùng | Nội dung |
| --- | --- |
| Thanh trên | Ô Follow, kết quả ("Reached all 3 in 150 ms"), Only this message, Pause, Clear, Add source |
| Circuit | Broker nằm đúng trên cột của nó, có lọc và bỏ từng nguồn |
| Bảng | Giờ nhận và một cột cho mỗi nguồn |
| Panel phải | Chi tiết message, payload, Publish a copy, Save as template |
| Panel phải | Publish (mở bằng nút trên thanh trên) |

**Hành vi**
- Follow nhận key hoặc bất kỳ giá trị nào trong payload.
- Pause chỉ dừng hiển thị, buffer vẫn nhận: nút ghi "Resume (128 waiting)".
- Cuộn lên thì ngừng tự cuộn và hiện "24 new messages".
- Đủ 5 nguồn thì tắt Add source. Từ 4 nguồn trở lên, nhãn cột chuyển sang bản gọn.

**Phím tắt:** `/` ô Follow, mũi tên đổi message, `Space` tạm dừng, `P` publish, `Esc` đóng.

**API** (theo HLD, chưa có code)
- `POST /api/streams`, `GET /api/streams/{id}/events`: một kết nối SSE cho cả tab
- `POST /api/streams/{id}/tails`, `DELETE /api/streams/{id}/tails/{tail_id}`: viewer có quyền đọc connection đó
- `POST /api/connections/{name}/publish`: editor
