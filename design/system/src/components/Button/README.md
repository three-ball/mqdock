Nút hành động. Mỗi vùng chỉ có một nút `primary`, các nút còn lại để mặc định.

- `primary` là nền `text`, chữ `surface`. Không dùng `accent` cho nút: màu nhấn chỉ dành cho message đang theo.
- `danger` chỉ đổi màu chữ sang `error`, và luôn mở hộp thoại xác nhận trước khi xóa.
- Nút bật/tắt dùng `aria-pressed`. `IconButton` bắt buộc có `label`.
- Nhãn là động từ kèm đối tượng: "Publish message", "Add source". Nút bị tắt phải có lý do nằm gần nó hoặc trong `title`.
