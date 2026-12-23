# Design · mqdock

Nguồn chuẩn, sửa ở đây rồi chạy `python3 design/build.py`:

| File trong `design/` | Chứa |
|---|---|
| `tokens.json` | màu, chữ, khoảng cách, bo góc, bóng, cho sáng và tối |
| `app.css` | bố cục và trạng thái của các class `mq-*` |
| `core.js` | icon, logo broker, hình Circuit |
| `app.js` | mockup bấm được |
| `components.js` | component React tham khảo |
| `system/src/` | README, hướng dẫn viết React, bản xem trước từng component và màn |

`tokens.css`, `mockup.html` và `system/project/` là file sinh ra, không sửa tay. Riêng `tokens.css` được commit vì web UI (`web/`) import nó và `app.css`; CI kiểm tra nó khớp với `tokens.json`.

Bản xem trên web: https://claude.ai/artifact/82Ws8MExkNtwrWczetDhrS

Quy tắc màu, chữ, bố cục, câu chữ và quyền: [design/system/src/README.md](design/system/src/README.md). Quy tắc của Circuit: [CircuitFlow](design/system/src/components/CircuitFlow/README.md).

Font: Reddit Sans và Reddit Mono, giấy phép OFL, đóng gói trong `design/fonts/`. Geist đã bỏ.
