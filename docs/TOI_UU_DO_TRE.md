# Tối ưu độ trễ Q1–Q4, ngày 30/12/2026

## Phạm vi và phép đo

Giữ sáu query, Kafka → Bronze/Silver Delta → model LR thật → sentiment Delta/Postgres → cửa sổ Q4. Độ trễ review là `tiki_reviews.updated_at - ingest_ts`, chưa bao gồm chu kỳ refresh của Grafana. Đây không phải job demo rút gọn tại `src/demo/stream_job.py`.

Máy thử chỉ có khoảng 8 GB RAM; Docker được cấp 3,707 GiB dùng chung cho Kafka, Spark, Postgres và Grafana. Kết quả là phép đo trên một host, một worker; chưa phải cam kết hiệu năng production.

Mỗi lượt đo gửi 3.000 review ở 20 review/s, kèm 500 sản phẩm ở 100 sản phẩm/s, dùng round mới. Đợi xử lý hết rồi đối chiếu số review, số được chấm và từng cửa sổ 60 giây trượt 10 giây. Không chạy test Spark song song với benchmark.

| Lượt | p50 (s) | p95 (s) | p99 (s) | Kết quả kiểm tra |
|---|---:|---:|---:|---|
| Gốc, round 29976265 | 83,15 | 128,83 | 132,80 | 3.000 review; 967 được chấm; Q4 đúng |
| Tối ưu xử lý, round 34 | 64,31 | 111,85 | 117,84 | 3.000 review; 967 được chấm; 21 cửa sổ đúng |
| Thêm layout gộp file, round 35 | 20,87 | 58,11 | 63,56 | 3.000 review; 967 được chấm; 21 cửa sổ đúng |
| Layout gộp file, chạy tiếp round 36 | 32,91 | 59,82 | 65,02 | 3.000 review; 967 được chấm; 21 cửa sổ đúng |
| Thử tắt SQL codegen, round 37 — đã bỏ | 47,93 | 84,74 | 90,74 | 3.000 review; 967 được chấm; 20 cửa sổ đúng |

Bằng chứng lượt gốc: [DEMO_HE_THONG_20261230.json](evidence/DEMO_HE_THONG_20261230.json). Các lượt bị dừng/restart trong quá trình thử chỉ dùng để kiểm tra phục hồi, không đưa vào bảng so sánh latency.

Hai lượt layout cùng cấu hình cho thấy kết quả có dao động; không thể lấy batch nhanh nhất làm hiệu năng ổn định. Round 36 có cửa sổ giao với round 35: Q4 toàn cục có 5.979 lượt đóng góp trong phạm vi kiểm tra, trong đó riêng round 36 đóng góp 5.802 (=967×6). Công cụ đo đối chiếu cửa sổ với **tất cả** review cùng model trong khoảng thời gian tương ứng, còn latency/số review được lọc riêng theo round.

Bằng chứng: [round 34](evidence/TOI_UU_XU_LY_20261230.json), [round 35](evidence/TOI_UU_LAYOUT_KET_QUA_20261230.json), [round 36](evidence/TOI_UU_LAYOUT_LUOT_2_20261230.json), [manifest layout](evidence/TOI_UU_LAYOUT_20261230.json). Đây là thử nghiệm thực tế tuần tự, không phải thử A/B trên các snapshot phần cứng/dữ liệu giống hệt nhau; bảng Silver tích lũy thêm dữ liệu qua từng lượt.

Thử `spark.sql.codegen.wholeStage=false` và `spark.sql.codegen.factoryMode=NO_CODEGEN` làm kết quả xấu hơn cấu hình layout trước đó, nên đã bỏ hai tùy chọn và khởi động lại pipeline với SQL codegen mặc định. [Kết quả thử](evidence/TOI_UU_THU_NO_CODEGEN_20261230.json) được giữ để giải thích quyết định, không dùng làm số đo của cấu hình cuối. Số cửa sổ 20 hay 21 phụ thuộc timestamp đầu/cuối và những review nào đủ điều kiện chấm; kiểm tra đúng bằng SQL, không ép số cửa sổ cố định.

Kết quả giữ lại: hai lượt cùng cấu hình cuối có p50 20,87–32,91 giây và p95 58,11–59,82 giây, giảm khoảng 60–75% và 54–55% so với lượt gốc. Chưa đạt mức 2–4 giây của luồng demo rút gọn trước đây. Không suy ra SLA từ hai lượt thử này.

Thời gian từng bước và tiến độ sáu query, gồm cả thử cấu hình đã bỏ: [stages JSONL](evidence/TOI_UU_20261230_STAGES.jsonl), [StreamingQueryProgress JSONL](evidence/TOI_UU_20261230_PROGRESS.jsonl). Dùng `runId`, tên query và timestamp để phân biệt các lần khởi động; `batchId` có thể bắt đầu lại khi đổi checkpoint trong lần chuyển layout.

## Các thay đổi và lý do

- `config.py`, `bronze.py`: trigger review Q2/Q3/Q4 còn 2 giây; Bronze 10 giây, sản phẩm 30 giây. Đây là chu kỳ yêu cầu, không phải bảo đảm batch hoàn thành trong 2 giây. Sản phẩm chấp nhận cập nhật chậm hơn để dành tài nguyên cho review.
- `spark-defaults.conf`: driver/executor mỗi tiến trình 768 MB heap, shuffle mặc định 2, Delta snapshot 1 task. Giới hạn luồng JVM và BLAS phù hợp máy nhỏ. Không tăng heap vượt RAM Docker. Checkpoint state Q4 cũ giữ số partition cũ để đọc được state.
- `fairscheduler.xml`, `spark.py`, `main.py`: chia pool FAIR, ưu tiên Silver review và sentiment. Warm-up model thật trước khi phát dữ liệu giúp giảm chi phí tải model ở batch đầu.
- `transforms.py`: giữ `_corrupt_record` đến khi flatten rồi bỏ. Vẫn nhận diện JSON lỗi nhưng tránh dựng lại nested struct làm kế hoạch Catalyst lớn.
- `silver.py`: cache rồi dùng một aggregate xác định cả dòng đúng/sai; giảm action kiểm tra rỗng. Giữ MERGE theo review_id để chống trùng qua nhiều batch; `finally` giải phóng cache khi ghi lỗi.
- `sentiment.py`: bỏ action `isEmpty` trước append Delta; giới hạn file ghi, giữ `txnAppId/txnVersion` để retry không nhân đôi bản ghi. Delta vẫn ghi trước Postgres; cache được giải phóng khi một sink lỗi.
- `pg.py`: batch nhỏ tối đa 1.000 dòng ghi bulk qua driver, giảm việc chạy Python task chỉ để mở kết nối Postgres. Batch lớn dùng sink phân tán. Có thể đặt `PG_DRIVER_MAX_ROWS=0` để luôn ghi phân tán. Đây là tối ưu cho tải demo, cần điều chỉnh khi tăng tải/kích thước nội dung.
- `windows.py`, `pg.py`: với Q4 phải materialize toàn bộ output stateful trước khi chọn đường ghi; không dùng `limit` để cắt việc cập nhật state.
- `metrics.py`: ghi thời gian các bước và StreamingQueryProgress xuống volume Linux; log nóng ở `/tmp/tiki-pipeline.log`. Tránh ghi liên tục lên Windows bind mount. Metrics không thêm Spark action.

## Layout Delta nhỏ

Trước khi chuyển, Silver có 187 file Parquet cho 15.000 review tích lũy từ các lượt thử. Phân vùng tháng và nhiều file nhỏ không phù hợp lượng dữ liệu này. Bản mới giữ cột `review_month` nhưng bỏ partition vật lý theo tháng; chỉ thu thập thống kê ba cột đầu và checkpoint log Delta mỗi 100 commit. Khi dữ liệu lớn cần đánh giá lại cách partition và thời gian khởi động đọc log.

`src/streaming/optimize_layout.py` là công cụ chuyển **offline**: bắt buộc dừng pipeline, tạo bảng mới, đối chiếu số dòng và `exceptAll` hai chiều, copy checkpoint Kafka Q2 rồi mới kích hoạt manifest `/data/lake/_layout.json`. Dữ liệu/checkpoint gốc được giữ lại. Q3/Q4 dùng checkpoint mới để xây lại toàn bộ dữ liệu downstream; phải chờ backfill xong mới phát lượt demo mới. Backfill upsert lại `updated_at` Postgres nên số latency lịch sử phải lấy từ JSON bằng chứng đã chụp, không tính lại từ bảng đang chạy.

Các job batch đọc đường dẫn từ `src.common.config` sẽ dùng layout được kích hoạt. Công cụ tự viết đọc cứng `/data/lake/silver/reviews` phải chuyển sang config/manifest. Không xóa manifest đơn lẻ để rollback sau khi pipeline đã nhận thêm dữ liệu: cần phục hồi đồng bộ bảng và checkpoint, kiểm tra Kafka còn giữ đủ offset.

Delta khuyến nghị tránh partition nhỏ và tránh thống kê chuỗi dài: [best practices](https://docs.delta.io/best-practices/), [optimizations](https://docs.delta.io/optimizations-oss/).

## Chạy lại

Đã chạy 18 test (unit, Kafka/Delta Q1–Q2, retry Q3, SQL cửa sổ giao nhau), tất cả pass. Lượt gần nhất mất 94,78 giây, chỉ có cảnh báo deprecation `distutils` của PySpark. `git diff --check` không báo lỗi khoảng trắng. Test lỗi worker/Kafka retention và thử tải nhiều host vẫn nằm ngoài phạm vi lần này.

```powershell
.\scripts\run_pipeline.ps1
docker compose exec spark-master tail -f /tmp/tiki-pipeline.log
docker compose exec spark-master python3 -m src.streaming.control status
```

Mặc định chạy Spark standalone master–worker. `-Mode compact` dùng local[2], là cấu hình tùy chọn cho máy nhỏ, chưa có kết quả benchmark cuối tương đương để thay thế mặc định.

Grafana: <http://localhost:3000/d/tiki-sentiment>. Dừng pipeline giữ dữ liệu và checkpoint:

```powershell
docker compose exec spark-master python3 -m src.streaming.control stop
```

Đo round mới bằng `python3 -m src.streaming.measure --round <round_id> --sent 3000 --wait-seconds 600 --out /data/bench/optimization/result.json` trong container spark-master. Công cụ chỉ đọc Postgres; xác nhận số review và đối chiếu các cột tổng hợp của từng cửa sổ, không chỉ tổng số dòng.

Để xem riêng lượt round 36 trên Grafana, chọn khoảng ingest UTC `2026-12-30 07:46:56.397` đến `07:49:26.030` (giờ Việt Nam 14:46:56–14:49:26). Khoảng `Last 15 minutes` gộp nhiều lượt thử và backfill, không đại diện một benchmark. Panel “lần cập nhật gần nhất” tăng dần khi producer đã dừng; đó không phải latency xử lý một review mới.
