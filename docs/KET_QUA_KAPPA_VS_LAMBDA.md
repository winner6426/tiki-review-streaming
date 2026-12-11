# Kappa và Lambda: kết quả và lựa chọn

## Cách đo

- Cả hai kiến trúc dùng chung Kafka, Spark (trigger 10 s), Postgres và cửa sổ 10 giây.
- Tốc độ gửi tăng dần 100 → 300 → 500 review/s, mỗi mức 60 giây. Tổng khoảng 54,7 nghìn review, trong đó 5% bị gửi trùng.
- Chạy với 3 model: NB, LR và SVM.
- **Độ trễ**: thời gian từ lúc gửi review tới lúc review đã ghi vào Postgres.
- **Sai số**: con số dashboard đang hiển thị so với số đúng.
- Khác biệt giữa hai kiến trúc:
  - **Kappa**: một luồng streaming duy nhất, loại trùng ngay trong luồng.
  - **Lambda**: speed layer không loại trùng, cộng thêm một batch layer cứ 60 giây tính lại toàn bộ lịch sử để sửa số.

## Kết quả ở 500 review/s

| Model | Kiến trúc | p50 (s) | p95 (s) | p99 (s) | Sai số TB | Sai số lớn nhất | Cửa sổ đúng tuyệt đối |
|---|---|---|---|---|---|---|---|
| NB | Kappa | 1,98 | 3,15 | 3,60 | 0% | 0% | 100% |
| NB | Lambda | 1,39 | 2,97 | 3,80 | 2,1% | 5,0% | 52% |
| LR | Kappa | 1,61 | **2,79** | **3,35** | 0% | 0% | 100% |
| LR | Lambda | 1,55 | **6,08** | **6,95** | 2,7% | 5,2% | 43% |
| SVM | Kappa | 1,49 | **2,34** | **2,61** | 0% | 0% | 100% |
| SVM | Lambda | 1,60 | **10,10** | **11,30** | 1,9% | 4,8% | 57% |

Thời gian một lần chạy batch layer (SVM) tăng dần theo lượng lịch sử: 8,9 s → 11,0 s → 13,1 s.

Số liệu đầy đủ ở [data/bench/arch/RESULTS.md](../data/bench/arch/RESULTS.md).

## Vì sao Lambda chậm hơn

1. **Batch layer tranh tài nguyên với speed layer.**
   - Cứ 60 giây, batch layer đọc lại toàn bộ lịch sử và chạy lại model trên cùng cụm Spark.
   - Trong lúc đó, các micro-batch của speed layer phải chờ, nên phần đuôi độ trễ tăng vọt.
   - p50 gần như không đổi, nhưng p95/p99 tăng gấp 2–4 lần.
   - Model càng nặng thì càng tệ: SVM có p99 11,3 s, so với 2,6 s ở Kappa.
2. **Batch layer ngày càng chậm.**
   - Mỗi lần chạy, batch layer tính lại *toàn bộ* lịch sử chứ không chỉ phần dữ liệu mới.
   - Dữ liệu càng nhiều thì mỗi lần chạy càng lâu và chiếm tài nguyên càng lâu.
3. **Số liệu sai cho tới khi batch layer sửa.**
   - Speed layer của Lambda không loại trùng, nên dashboard đếm dư 2–3% và có lúc lệch tới 15%.
   - Phải chờ lần chạy batch kế tiếp, tối đa 60 giây, thì số mới đúng.
4. **Phải viết và duy trì hai bộ code** (speed layer và batch layer), cộng thêm phần ghép kết quả theo mốc cắt (cutoff).

## Vì sao nên dùng Kappa

- **Đuôi độ trễ thấp và ổn định:** p99 dưới 3,6 s với cả 3 model.
- **Dashboard đúng 100% ngay lập tức**, vì loại trùng exactly-once ngay trong luồng.
- **Chỉ có một bộ code.** Khi đổi model, tính lại bằng cách replay từ Delta/Kafka qua chính luồng đó.
- **Không có lợi ích nào bù lại cho Lambda:**
  - Model chấm từng review độc lập, nên chạy trong luồng streaming cũng ra kết quả giống như chạy batch.
  - Batch layer không làm kết quả chính xác hơn, chỉ tốn thêm tài nguyên.

**Kết luận:** với dự án này, Kappa vừa nhanh hơn, vừa đúng hơn, vừa đơn giản hơn.

> Hạn chế: chạy trên một máy, mỗi cấu hình chạy một lần, mỗi mức tốc độ chỉ kéo dài 60 giây.
