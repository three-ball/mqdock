# Backlog mqdock (cập nhật 2026-12-24)

## Nhắc trước mỗi đợt release
- [ ] **Test mTLS** trên môi trường thật: MQTT, Kafka, Redis. (Đã test OK: Kafka và EMQX không mTLS.)
- [ ] Chạy lại toàn trình bằng stack giả lập ở `testing-stack` (6 topic, có ca quá hạn).
- [ ] Cập nhật README và ảnh cho các tính năng mới.
- [ ] Gắn tag (bản sau `v0.3.0` đề xuất là `v0.4.0` vì có tính năng mới).

## Phase tiếp: v0.4, gọn và dùng được hằng ngày
| # | Việc | Trạng thái | Cần bạn quyết |
|---|---|---|---|
| 1 | Filter chỉ giữ message khớp, topic ồn không đẩy trôi | Làm trước, chờ duyệt | |
| 2 | Sau khi tải lại trang, thêm lại các source đang xem bằng một nút | Làm trước, chờ duyệt | |
| 3 | Lưu "view": cả bộ cột và thứ tự, đặt tên, dùng chung team (editor trở lên được lưu, xoá) | Đã làm, chờ duyệt | |
| 4 | Kafka chấp nhận cert chỉ có CN (như MQTT, Redis) | Chưa, chưa ai gặp | |
| 5 | MQTT 3.1.1 và 5 cùng đi proxy theo `ALL_PROXY` (`socks5://`, `http://`), trừ `NO_PROXY` | Đã làm, chờ duyệt | |
| 6 | Phát hành: image build sẵn và file chạy đơn cho máy không có sudo | Chưa | chờ duyệt cho repo public |

## Đề xuất thêm (chưa chốt)
| Việc | Được gì |
|---|---|
| Tạo flow từ đường đi đang follow | Khỏi viết YAML tay |
| Thống kê độ trễ từng chặng và danh sách message không tới đích | Thấy ca quá hạn mà không phải dò từng id |
| Xuất đường đi của một message ra Markdown/JSON | Dán vào ticket |
| Xem key Redis được ghi, hết hạn như một cột (keyspace notifications) | Có thể không cần code, nhưng Redis phải bật; chưa thử |

## v0.5 (roadmap)
| Việc | Cần bạn quyết |
|---|---|
| Giải mã Protobuf | schema lấy từ đâu (upload `.proto` hay schema registry) |
| Đăng nhập một lần (OIDC) | dùng IdP nào, map role ra sao |
| Load mode (bắn tải) | giới hạn an toàn, cấm trên connection nào |

## v1.0 (roadmap)
- Đọc rule của EMQX và tự vẽ đường đi của message (giải quyết tận gốc việc sắp thứ tự cột).

## Chưa lên kế hoạch
Flow chạy theo lịch, Redis Streams và Cluster, Postgres và nhiều replica.

## Hạn chế đã biết
- Kafka: partition thêm sau khi đã subscribe thì không được đọc, thêm lại source là xong.
- Workspace giữ tối đa 5.000 message mỗi source, không lưu xuống đĩa.
- Đăng nhập sai nhiều lần được đếm trong RAM, restart là quên.
- Server chạy HTTP; mở ra ngoài máy cần TLS.
