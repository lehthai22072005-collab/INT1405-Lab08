# Lab 8 — Distributed Gossip & Quorum Store

## Thông tin bài nộp

- Sinh viên: **Lê Hồng Thái**
- Mã sinh viên: **N23DCCN054**
- Email trường: **n23dccn054@student.ptithcm.edu.vn**
- Đơn vị: Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện TP. Hồ Chí Minh
- Môn học: **INT1405 – Hệ thống Phân tán**

Đề: `Lect08_consistency_protocols and quorum_systems.pdf, slide 36–38 (trang PDF 41–43)` trong Htpt.zip.

## Chạy

Từ thư mục chứa file chạy, dùng Python 3.10 trở lên. Trên Windows dùng `py -m venv .venv` và thay `.venv/bin/python` bằng `.venv\Scripts\python.exe`.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python app.py
```

Mở http://127.0.0.1:5108. Ctrl+C để dừng.

## Cách hoạt động và ví dụ

Năm TCP replica S1…S5 giữ map `key → {value, version_number, is_tombstone}` trong RAM. Một client proxy ghi tuần tự cấp version tăng dần; mỗi replica có thread chọn peer ngẫu nhiên mỗi 2 giây và đồng bộ push-pull qua TCP.

NR/NW phải thỏa `NR+NW>5`, `2NW>5`; mặc định 3/3. Ghi thành công khi đủ NW ACK. Đọc đủ NR câu trả lời và lấy version cao nhất; tombstone cao nhất tương đương đã xóa.

1. **Ghi quorum, còn replica cũ**: Bob v1 mới ở S1,S2,S3; S4,S5 trống. Demo tạm tắt gossip để nhìn rõ. Bật lại gossip rồi đợi hội tụ, hoặc S1 → S4 bằng Push-pull ngay.
2. **Xóa bằng tombstone**: ghi tombstone v2, đồng bộ sang S4 và S5. Bản Bob v1 không thể thắng tombstone v2; không xóa sạch dấu xóa khỏi bộ nhớ.
3. **Thiếu quorum**: tắt ba replica, còn hai; NW=3 bị từ chối. Có thể tự đổi node ngắt/bật lại và thử đọc/ghi với cấu hình khác hợp lệ.

Muốn thấy đọc chọn version cao nhất giữa dữ liệu lệch: tạm tắt gossip, ghi Bob ở S1/S2/S3, ngắt S1, ghi Carol (v2) ở S2/S3/S4 rồi bật S1 lại. Đọc NR=3 lấy S1 trống, S2/S3 v2 và trả Carol.

Thao tác ghi kiểm tra sơ bộ số node sống trước khi ghi. Nếu lỗi xảy ra giữa lúc ghi, ghi có thể một phần và sẽ báo chưa đủ ACK; không xác nhận thành công. Replica reboot có RAM trống, nhận lại dữ liệu khi gossip được bật và liên lạc thành công. Tombstone giữ đến Reset, chưa có garbage collection an toàn. Đây là mô hình một writer/proxy tuần tự, không hỗ trợ xung đột version từ nhiều writer độc lập.

## Cấu trúc

`app.py` phục vụ web và API Flask, `engine.py` chứa thuật toán của bài, `core.py` cung cấp tiện ích nền. Giao diện nằm trong `templates/` và `static/`. Có thể tải trace JSON trực tiếp từ trang web.

## Minh chứng

- [Ảnh chụp thực nghiệm](evidence/demo.png)
- [Trace gossip, quorum và tombstone](evidence/gossip-quorum-trace.json)
- [Nhật ký console](evidence/console.txt)
