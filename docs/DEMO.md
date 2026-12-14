# Demo: sentiment streaming bằng model ML + giao diện realtime

Bản demo chạy được ngay, tách riêng khỏi pipeline chính (bronze/silver/gold trong `TODO_CODE.md`). Nó cho thấy model ML chấm sentiment ngay trong luồng Spark Structured Streaming và kết quả hiện trên web theo thời gian thực.

```
Producer (trong app.py, 10–500 review/s)
  → Kafka tiki.reviews.demo (6 partition)
  → Spark Structured Streaming: pandas_udf chạy model TF-IDF + LR cho từng review
  → foreachBatch: gom cửa sổ 10 giây + ghi Postgres trong 1 giao dịch
  → web UI http://localhost:8501 (tự cập nhật mỗi giây)
```

## Chạy

```bash
bash src/demo/run_demo.sh          # bật Kafka, Postgres, Spark và server UI
# mở http://localhost:8501, chọn tốc độ rồi bấm "Bắt đầu"
bash src/demo/run_demo.sh stop     # dừng demo (container vẫn chạy)
docker compose stop                # tắt hẳn
```

Bấm "Bắt đầu" thì Spark mất khoảng 30 giây để khởi động và nạp model lên executor. Producer tự phát khi job đã sẵn sàng. Mỗi lần bắt đầu, các bảng `demo_*` được xóa sạch.

Yêu cầu: image `tiki-spark:3.5.5` đã build, có model `data/bench/models/lr.joblib` và dữ liệu `data/bench/stream.parquet` (tạo ở phần benchmark). `data/bench/demo_products.parquet` (tên sản phẩm) là tùy chọn.

## Trên giao diện có gì

| Phần | Ý nghĩa |
|---|---|
| Thanh trên cùng | Đổi tốc độ phát (10 / 50 / 100 / 200 / 500 review/s) ngay khi đang chạy, tạm dừng phát, dừng hẳn |
| **Mô phỏng đợt chê (20 s)** | Trong 20 giây, 70% review gửi đi là review 1–2 sao. Đường tỉ lệ tích cực tụt xuống rồi hồi lại, cho thấy dashboard phản ứng trong vài giây |
| Chuỗi Producer → … → Giao diện | Trạng thái và số liệu từng chặng |
| Thẻ số liệu | Tổng review đã chấm, throughput, độ trễ p50/p95/p99 trong 30 giây gần nhất, tỉ lệ tích cực |
| Tỉ lệ tích cực theo cửa sổ 10 giây | Model (theo nội dung) so với số sao 4–5. Cửa sổ ngoài cùng đang mở, vẽ bằng chấm rỗng |
| Số review mỗi cửa sổ | Phần đỏ là review model đoán không tích cực |
| Độ trễ theo từng giây | p50 và p95 của thời gian từ lúc gửi tới lúc nằm trong Postgres |
| Review vừa được chấm | Nội dung, số sao, nhãn, xác suất tích cực, độ trễ của từng review |
| Model và số sao nói ngược nhau | 4–5 sao mà xác suất tích cực ≤ 0,2, hoặc 1–2 sao mà ≥ 0,8 |
| Accuracy so với số sao (30 s) | Tỉ lệ review mà nhãn model trùng với nhãn suy từ số sao, tính realtime, kèm ma trận nhầm lẫn |
| Chất lượng model (đo offline) | Accuracy, macro-F1, precision/recall/F1 lớp chê trên 290 review gán tay và 4.000 review theo số sao, cho NB/SVM/LR, có và không làm sạch nhãn (`src/bench/clean_labels.py`) |
| Micro-batch gần nhất | Số review, thời gian đọc Kafka + chạy model, thời gian ghi Postgres |

## Kết quả đo được (15/11/2026, máy dev, 100 review/s)

| Chỉ số | Giá trị |
|---|---|
| Throughput | khoảng 100 review/s (theo kịp producer) |
| Độ trễ p50 / p95 / p99 | khoảng 2,0 s / 3,4 s / 4,0 s |
| Mỗi micro-batch | khoảng 100–130 review, đọc Kafka + chạy model khoảng 0,7–1,1 s, ghi Postgres khoảng 0,03–0,05 s |
| Đợt chê | Tỉ lệ tích cực theo model tụt từ khoảng 82% xuống khoảng 32% trong cửa sổ đầu tiên của đợt chê |

Mỗi con số chỉ đo trong một lượt chạy vài phút.

## Cách làm, và chỗ khác với pipeline chính

- **Ghi đúng một lần (exactly-once):** mỗi batch ghi review, cộng dồn cửa sổ và ghi dòng `demo_batches` trong **một giao dịch**. Nếu `batch_id` đã có thì bỏ qua, nên Spark chạy lại batch cũng không cộng trùng.
- **Gom cửa sổ trên driver bằng pandas, không dùng `groupBy` của Spark.** Batch đã được collect về driver để ghi từng review, nên gom luôn ở đó. Bản đầu dùng thêm một job `groupBy` của Spark cho mỗi batch, làm p50 tăng lên khoảng 4 s. Bỏ job đó thì p50 còn khoảng 2 s. Pipeline chính (`TODO_CODE.md`, Q4) vẫn dùng cửa sổ stateful của Spark, vì không collect dữ liệu về driver.
- **Cửa sổ theo thời điểm vào Kafka**, không theo `created_at`, vì review phát lại có thể từ nhiều năm trước.
- **Model:** dùng `data/bench/models/lr.joblib` (TF-IDF + LR, có làm sạch teencode, macro-F1 khoảng 0,85 so với nhãn suy từ số sao) qua `src/bench/models.py`.
- **Không có Delta, không dedupe theo `review_id`:** demo phát lặp lại 30.000 review nên dùng `msg_id` (số thứ tự của producer) làm khóa.

## File

| File | Vai trò |
|---|---|
| `src/demo/app.py` | Web server (thư viện chuẩn), producer chỉnh được tốc độ, bật/tắt job Spark, API `/api/snapshot` |
| `src/demo/stream_job.py` | Job Spark: Kafka → model → Postgres |
| `src/demo/index.html` | Giao diện, biểu đồ SVG tự vẽ (không cần internet) |
| `src/demo/common.py` | Hằng số dùng chung |
| `src/demo/run_demo.sh` | Bật / tắt demo |

Bảng Postgres: `demo_reviews` (từng review), `demo_window` (cửa sổ 10 giây), `demo_batches` (thời gian từng batch).

Xem log khi có lỗi: `docker compose exec spark-master tail -50 /tmp/demo_job.log` (job Spark) và `/tmp/demo_app.log` (server UI).
