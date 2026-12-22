Hình chính của mqdock: các broker nối nhau bằng những làn song song, message đang theo là một chấm sáng chạy qua từng broker.

**Đọc hình.** Mỗi làn ứng với 2 msg/s, tối thiểu 1 và tối đa 21. Vệt nhỏ chạy dọc làn là lưu lượng nền. Nét `accent` là message đang theo, nhãn `+38 ms` là độ trễ giữa hai broker. Broker nào đã nhận thì viền sáng lên.

**Bên dùng cung cấp**
- `sources`: `{id, kind, topic, connection, mode, rate, down}`, theo thứ tự cột của bảng.
- `path`: `{source, at}` theo thứ tự thời gian, `at` tính bằng ms.
- `links`: `{from, to, rate}`. **Chỉ truyền khi có key xuất hiện ở cả hai nguồn.** mqdock suy ra liên kết từ key, không biết đường đi thật, nên không được vẽ làn khi chưa có bằng chứng.
- `paused` dừng chuyển động. `once` chạy một lần rồi đứng, dùng cho kết quả flow.

**Hình học.** Ô broker 48px, bo `radius-lg`. Góc làn bo tối đa 9px, nét 1px. Phát lại chậm khoảng 16 lần, dài từ 1,6 đến 4,2 giây, nghỉ 1,8 giây rồi lặp.

**Giảm chuyển động.** Khi hệ điều hành bật giảm chuyển động, hình đứng yên ở trạng thái cuối và mọi broker đã nhận đều sáng.
