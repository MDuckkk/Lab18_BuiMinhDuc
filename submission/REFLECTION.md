# Reflection — Lab 18 Lakehouse

## Anti-pattern dễ vướng nhất: Small-File Problem

Anti-pattern mà em dễ vướng nhất là **small-file problem** — tình trạng pipeline sinh ra hàng trăm file nhỏ thay vì ít file lớn.

Trong thực tế, các hệ thống streaming hoặc micro-batch thường ghi dữ liệu liên tục với tần suất cao — mỗi lần ghi tạo ra một file riêng. Sau vài ngày vận hành, một bảng có thể tích lũy hàng nghìn file nhỏ vài KB. Khi query, engine phải mở từng file một để đọc metadata và dữ liệu, dẫn đến latency tăng theo cấp số nhân.

Lý do em dễ vướng là vì vấn đề này **không lộ ra ngay lập tức**. Lúc mới build pipeline, bảng còn ít file nên query vẫn nhanh. Chỉ sau vài tuần hoặc vài tháng, khi file count tăng lên, hiệu năng mới bắt đầu suy giảm rõ rệt — lúc đó việc debug và tìm nguyên nhân tốn nhiều thời gian hơn.

Bài lab NB2 cho thấy rõ: 200 file nhỏ làm query chậm đáng kể, và sau khi chạy `OPTIMIZE + Z-ORDER`, tốc độ cải thiện nhiều lần. Giải pháp phòng ngừa là lên lịch chạy OPTIMIZE định kỳ (ví dụ mỗi đêm) và chọn partition granularity phù hợp ngay từ đầu thay vì để tích lũy rồi mới xử lý.
