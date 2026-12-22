Bảng chung trục thời gian: mỗi hàng là một message, mỗi cột là một nguồn. Nhìn ngang biết message đã tới đâu, nhìn dọc biết mất bao lâu.

- Sắp theo giờ mqdock **nhận được**, không phải giờ của broker.
- Hàng cùng key với message đang theo có nền `selected`. Hàng đang mở có thêm viền `accent`.
- Phím: mũi tên lên/xuống đổi hàng, Enter mở, Space tạm dừng.
- Từ 4 nguồn trở lên, cột chỉ còn key; phần tóm tắt chuyển vào panel.
- Bản React phải dùng virtual scroll: tối đa 5 nguồn, mỗi nguồn giữ 5.000 message.
