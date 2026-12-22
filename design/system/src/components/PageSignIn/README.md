Đăng nhập bằng tài khoản local. Nút SSO chỉ hiện khi đã cấu hình OIDC.

**Thử:** mật khẩu `wrong` để xem báo lỗi, nhập sai lần hai để xem khóa tạm. Mật khẩu khác thì vào Workspace. Đừng nhập mật khẩu thật.

- Lỗi không nói sai ở tên hay mật khẩu.
- Bản mẫu khóa sau 2 lần để dễ xem. Ngưỡng thật theo requirements.

**API** (theo HLD, chưa có code)
- `POST /api/auth/login`, `POST /api/auth/logout`, `GET /api/auth/oidc/*`: public
