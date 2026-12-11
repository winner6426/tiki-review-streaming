# Chạy model ở speed layer hay serving layer

## Hai cách

- **Speed layer**: Spark chấm từng review ngay khi review đến, rồi gom theo cửa sổ 10 giây vào Postgres. Dashboard chỉ đọc vài dòng đã tính sẵn.
- **Serving layer**: Spark chỉ lưu review thô vào Postgres. Mỗi lần dashboard refresh, server mới lấy review của 5 phút gần nhất, chạy model rồi gom theo cửa sổ.

## Cách đo

- Model LR.
- Dashboard xem 5 phút gần nhất và refresh mỗi 5 giây, với 1 hoặc 3 người xem.
- Tốc độ gửi 100 → 300 → 500 review/s.

## Kết quả

| Model chạy ở | Người xem | Tốc độ | Lưu vào DB p95 / p99 (s) | Mỗi lần truy vấn p95 / p99 (s) | Refresh thực tế (s) |
|---|---|---|---|---|---|
| Speed layer | 3 | 100 | 2,14 / 2,40 | **< 0,01** | 5,0 |
| Speed layer | 3 | 500 | 2,26 / 2,67 | **< 0,01** | 5,0 |
| Serving layer | 1 | 100 | 1,00 / 1,42 | 1,49 / 1,55 | 5,0 |
| Serving layer | 1 | 500 | 0,70 / 0,98 | 9,52 / 9,73 | 7,2 |
| Serving layer | 3 | 100 | 1,09 / 1,43 | 3,65 / 3,73 | 5,0 |
| Serving layer | 3 | 300 | 0,78 / 1,15 | 16,60 / 18,19 | 7,1 |
| Serving layer | 3 | 500 | 0,72 / 0,87 | **26,62 / 26,83** | **22,8** |

Số liệu đầy đủ ở [data/bench/arch/RESULTS.md](../data/bench/arch/RESULTS.md).

## Đặt model ở speed layer thì tốt hơn

**Serving layer chỉ có một ưu điểm:** review vào DB nhanh hơn khoảng 1,5 giây, vì luồng không phải chạy model.

**Nhưng phải trả giá ở mỗi lần đọc:**

- **Mỗi lần refresh phải chấm lại hàng chục nghìn review.**
  - Cùng một review bị chấm đi chấm lại ở mỗi lần refresh và với mỗi người xem.
  - Speed layer chỉ chấm mỗi review đúng một lần.
- **Chi phí đọc tăng theo tốc độ × số người xem.**
  - 3 người xem ở 500 review/s: mỗi lần truy vấn mất khoảng 27 giây.
  - Dashboard chỉ được cập nhật khoảng 23 giây một lần thay vì 5 giây, và số liệu hiện ra đã cũ khoảng 25 giây.
- **Speed layer không bị ảnh hưởng:** dashboard truy vấn dưới 10 mili-giây và luôn cập nhật đều 5 giây, dù tốc độ hay số người xem là bao nhiêu.

**Nguyên tắc:** dữ liệu được ghi một lần nhưng đọc rất nhiều lần, nên **tính một lần lúc ghi** (speed layer) rẻ hơn **tính lại mỗi lần đọc** (serving layer).

Có thể cache kết quả ở serving layer để đọc nhanh hơn. Nhưng cache kết quả thực chất là tính sẵn, tức là quay về cách đặt model ở speed layer.

**Khi nào đặt model ở serving layer thì hợp lý:** khi ít người xem, dữ liệu nhỏ, hoặc cần truy vấn tùy ý mà không biết trước sẽ gom theo kiểu nào. Dashboard realtime của dự án không thuộc trường hợp đó.

> Hạn chế:
> - Chạy trên một máy, mỗi cấu hình chạy một lần.
> - Server ở serving layer là Python một tiến trình.
> - Mỗi mức tốc độ chỉ chạy 60 giây, nên khung 5 phút chưa đầy. Nếu khung đầy, serving layer sẽ còn chậm hơn.
