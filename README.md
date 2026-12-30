# Chạy demo Tiki Review Streaming

Chạy các lệnh bên dưới bằng **PowerShell tại thư mục gốc dự án**, nơi có `docker-compose.yml`.

```powershell
Set-Location 'D:\University\Project\Big data\tiki-review-streaming'
```

## 1. Chọn bản demo

| | Demo cũ | Demo mới |
|---|---|---|
| UI | Web HTML/CSS/JavaScript tự viết | Grafana |
| Địa chỉ | <http://localhost:8501> | <http://localhost:3000/d/tiki-sentiment> |
| Job chính | `src/demo/stream_job.py` | `src/streaming/main.py` |
| Luồng | Kafka → model → Postgres | Kafka → Q1/Q2 → Silver Delta → Q3 → sentiment Delta/Postgres → Q4 |
| Bắt đầu phát dữ liệu | Nút **Bắt đầu** trên UI | Lệnh producer trong PowerShell |
| Topic | `tiki.reviews.demo` | `tiki.reviews.raw`, `tiki.products.raw` |
| Bảng Postgres | `demo_reviews`, `demo_window`, `demo_batches` | `tiki_reviews`, `tiki_products`, `live_sentiment` |
| Cửa sổ | 10 giây, pandas trên driver | 60 giây trượt 10 giây, Spark stateful |
| Mục đích | Minh họa tương tác, phân loại cảm xúc và biến động dữ liệu | Trình diễn và đánh giá đầy đủ Q1–Q4 |

**Chạy lần lượt hai bản trên máy hiện tại.** Chúng dùng chung Spark worker và tài nguyên Docker; chạy đồng thời sẽ làm sai lệch phép đo latency. Hai bản dùng topic và bảng phục vụ riêng.

## 2. Chuẩn bị chung

- Mở Docker Desktop, đợi Docker Engine sẵn sàng.
- Không cần chạy Python trên Windows: các lệnh Python trong hướng dẫn chạy trong container.
- Dữ liệu/model nằm trong `data/`, được Git bỏ qua. Clone repo mới sẽ chưa tự có các file này.

Kiểm tra các file cần dùng:

```powershell
# Demo cũ: dữ liệu phát và model riêng của benchmark.
Test-Path data/bench/stream.parquet
Test-Path data/bench/models/lr.joblib

# Demo mới: kho replay và model Q3.
Test-Path data/source/replay/products.parquet
Test-Path data/source/replay/reviews
Test-Path data/models/lr.joblib

docker info
```

Các đường dẫn dữ liệu cần chạy phải trả về `True`. Nếu thiếu, cần khôi phục dữ liệu/model hoặc chuẩn bị lại theo hướng dẫn trong `docs/HUONG_DAN_CODE_1.md`, `docs/HUONG_DAN_CODE_3.md`; phần tạo dữ liệu demo cũ nằm trong `src/bench/build_dataset.py` và `src/bench/train_ml.py`.

Chỉ khi máy chưa có image Spark của dự án, build một lần:

```powershell
docker compose build spark-master
```

Image này dùng chung cho Spark master và worker. Các lệnh bên dưới chọn rõ service, không yêu cầu Kafka UI hoặc service batch tùy chọn.

## 3. Chạy demo cũ — UI cổng 8501

### Bước 1: Dừng pipeline mới nếu đang chạy

Nếu container `spark-master` đang chạy:

```powershell
docker compose exec -T spark-master python3 -m src.streaming.control stop
```

Lệnh này chỉ dừng pipeline Q1–Q4, giữ dữ liệu và checkpoint. Nếu chưa khởi động container, bỏ qua bước này.

### Bước 2: Khởi động hạ tầng

```powershell
docker compose up -d kafka postgres spark-master spark-worker
docker compose ps
```

Đợi Kafka có trạng thái `healthy`. App demo tự tạo topic `tiki.reviews.demo`.

App có bước tự chờ/thử lại kết nối Kafka trong khoảng 60 giây khi broker vừa khởi động. Nếu vẫn báo không kết nối được, kiểm tra `docker compose ps kafka` và `docker compose logs --tail 50 kafka`; từ trong container Spark, địa chỉ broker là `kafka:19092`.

### Bước 3: Mở backend/UI trong một cửa sổ PowerShell

```powershell
docker compose exec spark-master python3 -m src.demo.app
```

Giữ cửa sổ này mở khi demo. Khi xuất hiện dòng `[demo] UI: http://localhost:8501`, mở:

**<http://localhost:8501>**

Nếu UI đã chạy từ trước, mở địa chỉ hiện có; không khởi động thêm một app chiếm cùng cổng.

### Bước 4: Thao tác trình diễn

1. Chọn tốc độ gửi, có thể bắt đầu từ 20 review/giây rồi tăng dần.
2. Bấm **Bắt đầu**. App khởi động Spark, warm-up model, đợi job sẵn sàng rồi mới phát dữ liệu.
3. Theo dõi số review, nhãn cảm xúc, trường hợp lệch số sao và biểu đồ.
4. Dùng chức năng **đợt chê** để tăng tỷ lệ review 1–2 sao trong dữ liệu gửi, quan sát phản ứng của model và biểu đồ.
5. Dùng **Tạm dừng** nếu muốn ngừng producer trong khi vẫn giữ job.

Dữ liệu phát từ `data/bench/stream.parquet`, không phải crawl Tiki trực tiếp trong lúc demo. Đây là luồng rút gọn, không có Bronze/Silver và không thay thế bằng chứng triển khai Q1–Q4.

**Mỗi lần job demo cũ khởi động, code xóa dữ liệu trong ba bảng `demo_*` rồi tạo phiên demo mới.** Các bảng `tiki_*` và `live_sentiment` của demo mới không bị lệnh này xóa.

### Xem log và dừng demo cũ

Mở cửa sổ PowerShell khác để xem log Spark:

```powershell
docker compose exec spark-master tail -f /tmp/demo_job.log
```

Để dừng, bấm **Dừng** trên UI, đợi job chuyển sang `stopped`, sau đó nhấn `Ctrl+C` tại cửa sổ đang chạy `src.demo.app` để tắt web server.

Cũng có thể yêu cầu dừng qua API:

```powershell
Invoke-RestMethod -Uri 'http://localhost:8501/api/stop' -Method Post -ContentType 'application/json' -Body '{}'
Invoke-RestMethod -Uri 'http://localhost:8501/api/snapshot'
```

Lệnh API dừng job theo cách bất đồng bộ; kiểm tra `job.state` về `stopped` trước khi đóng app. `Ctrl+C` ở cửa sổ **tail log** chỉ thoát xem log.

### Nếu dùng Git Bash

Repo có script chạy nền UI:

```bash
bash src/demo/run_demo.sh
# Mở localhost:8501, bấm Bắt đầu.

# Khi kết thúc:
bash src/demo/run_demo.sh stop
```

Chọn cách PowerShell hoặc Git Bash, không khởi động cả hai. Script Git Bash không tự dừng pipeline Q1–Q4; cần dừng pipeline mới trước theo bước 1.

## 4. Chạy demo mới — Q1–Q4 và Grafana

### Bước 1: Dừng demo cũ

Bấm **Dừng**, đợi job cũ `stopped`, rồi tắt app cũ theo phần 3. Chỉ đóng tab trình duyệt không dừng producer/Spark.

### Bước 2: Khởi động pipeline

```powershell
.\scripts\run_pipeline.ps1
```

Nếu PowerShell chặn thực thi file script, chạy:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_pipeline.ps1
```

Script chạy Kafka, kafka-init, Postgres, Spark master/worker, Grafana rồi khởi động pipeline ở chế độ **standalone master–worker**. Lệnh sẽ giữ nguyên pipeline nếu nó đã chạy; không tạo thêm instance.

Theo dõi log trong cửa sổ khác:

```powershell
docker compose exec spark-master tail -f /tmp/tiki-pipeline.log
```

Đợi model warm-up xong và thấy đủ sáu query được khởi động:

```text
bronze_reviews
bronze_products
silver_reviews
silver_products
sentiment_reviews
window_sentiment
```

Lệnh khởi động trả về PID trước khi Spark sẵn sàng hoàn toàn. Đợi các dòng log trên rồi mới phát dữ liệu. Nhấn `Ctrl+C` để thoát xem log, pipeline vẫn tiếp tục chạy.

### Bước 3: Chép kho replay vào container

Kho `data/source/replay` trên Windows chưa được mount trực tiếp vào container. Chép nội dung vào `/tmp/tiki-replay`:

```powershell
docker compose cp data/source/replay/. spark-master:/tmp/tiki-replay
```

Chép lại nếu container được tạo lại hoặc kho replay trên máy thay đổi. Các producer bên dưới đọc bản sao này bằng `SOURCE_REPLAY=/tmp/tiki-replay`.

### Bước 4: Phát thông tin sản phẩm

Để có đủ metadata/tên sản phẩm trên dashboard, phát toàn bộ `products.parquet`:

```powershell
docker compose exec -T -e KAFKA_BOOTSTRAP=kafka:19092 -e SOURCE_REPLAY=/tmp/tiki-replay spark-master python3 -m src.ingestion.replay_producer --what products --rate 100 --rounds 1
```

Bước này có thể mất nhiều phút tùy số product. Dòng producer báo hoàn tất chỉ có nghĩa là đã gửi xong Kafka; Spark có thể còn đang xử lý. Nếu muốn đo latency review riêng, đợi nhánh sản phẩm xử lý xong trên Spark UI trước khi phát review.

Để chạy thử nhanh, thêm `--limit 500`. Khi đó chỉ có 500 product đầu; review của product chưa được nạp vẫn được phân loại, nhưng dashboard hiện `Sản phẩm #<id>` thay cho tên. Không cần phát lại toàn bộ product ở mọi lần demo nếu metadata đã có trong Postgres và còn phù hợp.

### Bước 5: Phát 3.000 review ở 20 review/giây

Chọn một round mới và lưu lại để dùng cho phép đo:

```powershell
# Round theo phút UTC, nằm trong phạm vi kiểu số nguyên của producer và review_id BIGINT.
$DemoRound = [long][Math]::Floor([DateTimeOffset]::UtcNow.ToUnixTimeSeconds() / 60)
Write-Host "Replay round: $DemoRound"

docker compose exec -T -e KAFKA_BOOTSTRAP=kafka:19092 -e SOURCE_REPLAY=/tmp/tiki-replay spark-master python3 -m src.ingestion.replay_producer --what reviews --rate 20 --limit 3000 --rounds 1 --start-round $DemoRound
```

Gửi 3.000 review mất khoảng 150 giây; sau đó tiếp tục đợi Spark xử lý hết. Giữ biến `$DemoRound` trong cửa sổ này cho bước 7.

- Muốn có review mới trong lượt tiếp theo: tăng `$DemoRound` trước khi chạy lại lệnh producer, ví dụ `$DemoRound++`.
- Phát lại cùng round giữ cùng `review_id`; Q2 chống trùng nên số review sạch có thể không tăng. Đây là hành vi đúng, không phải pipeline bị treo.
- Sau khi đã tăng round thủ công, tránh khởi tạo lại biến từ đồng hồ ngay trong cùng buổi nếu giá trị đó đã dùng.

### Bước 6: Mở Grafana và quan sát

**<http://localhost:3000/d/tiki-sentiment>**

Grafana không có nút khởi động producer. Dữ liệu đến từ lệnh ở bước 4–5 và được dashboard truy vấn từ Postgres.

1. Chọn khoảng thời gian có lần phát review vừa chạy, ví dụ `Last 15 minutes`.
2. Ban đầu chọn tất cả model/sản phẩm để tránh lọc nhầm dữ liệu.
3. Theo dõi tổng review, số được chấm, tỷ lệ tích cực, review lệch số sao và đồ thị Q4.
4. Nhánh review hỗ trợ lọc model/product. Các panel Q4 là tổng hợp toàn cục, không lọc riêng theo product/model trên dashboard.

Review ngắn hơn 10 ký tự vẫn được ghi vào `tiki_reviews`, nhưng không có nhãn model và không đi vào tổng hợp sentiment Q4. Vì vậy số **đã chấm** có thể nhỏ hơn tổng review.

### Bước 7: Đo kết quả của đúng lượt demo

Trong cửa sổ còn biến `$DemoRound`:

```powershell
docker compose exec -T spark-master python3 -m src.streaming.measure --round $DemoRound --sent 3000 --wait-seconds 600 --out "/data/bench/demo-$DemoRound.json"
```

Nếu mở cửa sổ PowerShell mới, gán `$DemoRound` bằng đúng số đã in ở bước 5, không tạo round mới cho phép đo.

Kết quả gồm số review, số được chấm, latency p50/p95/p99 và đối chiếu từng cửa sổ Q4. Khi xử lý đủ và các cửa sổ khớp, kết quả có `complete: true`. File JSON cũng xuất hiện trên Windows tại `data/bench/demo-<round>.json`.

Latency ở đây là `Postgres updated_at - Kafka ingest_ts`, chưa bao gồm chu kỳ refresh trình duyệt/Grafana. Nếu hai lượt replay giao nhau trong cửa sổ, Q4 tính chung các review liên quan; công cụ đo đã xử lý trường hợp này.

### Kiểm tra và dừng demo mới

```powershell
# Container đang chạy.
docker compose ps

# Tiến trình pipeline; đây không phải kiểm tra sức khỏe riêng từng query.
docker compose exec -T spark-master python3 -m src.streaming.control status

# Dừng Spark pipeline, giữ bảng và checkpoint.
docker compose exec -T spark-master python3 -m src.streaming.control stop
```

Nếu producer vẫn đang phát trong cửa sổ khác, dừng producer trước bằng `Ctrl+C` và đợi nó kết thúc, rồi mới dừng pipeline. Chỉ dừng pipeline sẽ không tự dừng producer riêng; Kafka có thể tiếp tục nhận dữ liệu.

Khởi động lại bằng `.\scripts\run_pipeline.ps1`; pipeline tiếp tục từ checkpoint. Không xóa checkpoint, bảng Delta hoặc `/data/lake/_layout.json` để làm mới demo. Với một lượt demo mới, dùng round mới.

## 5. Địa chỉ và xử lý lỗi thường gặp

| Địa chỉ | Công dụng |
|---|---|
| <http://localhost:8501> | UI demo cũ, chỉ có khi app cũ đang chạy |
| <http://localhost:3000/d/tiki-sentiment> | Dashboard demo mới |
| <http://localhost:8088> | Spark master và worker |
| <http://localhost:4040> | Spark application UI khi có job đang chạy |

| Hiện tượng | Cách kiểm tra |
|---|---|
| Docker báo không kết nối được | Mở Docker Desktop, kiểm tra `docker info` |
| `kafka.errors.NoBrokersAvailable` khi mở demo cũ | Kafka chưa sẵn sàng hoặc Spark chưa kết nối được `kafka:19092`; đợi Kafka `healthy`, kiểm tra log rồi chạy lại app. App hiện có retry lúc khởi động |
| UI cũ báo thiếu `stream.parquet`/model | Kiểm tra các file ở phần 2; hai bản dùng hai đường dẫn model khác nhau |
| Cổng 8501 đã được sử dụng | Kiểm tra UI đã chạy trước đó; không mở thêm `src.demo.app` |
| Producer mới không tìm thấy Parquet | Chép replay theo bước 3 và giữ đúng biến `SOURCE_REPLAY` trong lệnh producer |
| Grafana chưa có dữ liệu mới | Kiểm tra producer đã gửi, đủ sáu query đã khởi động, khoảng thời gian và bộ lọc dashboard |
| Review chỉ hiện mã product | Chưa phát metadata của product tương ứng; xem bước 4 |
| Gửi lại mà tổng review không tăng | Kiểm tra có dùng lại round cũ không |
| Latency cao | Đảm bảo chỉ một bản demo chạy, đợi backlog hết và đo đúng round; xem log pipeline/Spark UI |
| Chỉ số “từ lần cập nhật gần nhất” tăng khi ngừng gửi | Đây là tuổi của lần cập nhật cuối, không phải latency của review mới |

Để tạm dừng toàn bộ các container đã tạo mà không xóa chúng:

```powershell
docker compose stop
```

Trước đó hãy dừng producer/job/app theo hướng dẫn của từng bản. Ưu tiên `stop` khi nghỉ giữa các lần demo: Kafka hiện không có volume dữ liệu được cấu hình riêng, nên không dùng việc xóa/tạo lại container Kafka làm cách reset demo. Không dùng `docker compose down -v` nếu cần giữ dữ liệu lake/Postgres.

## 6. Tài liệu liên quan

- [Tối ưu độ trễ và các lượt đo thực tế](docs/TOI_UU_DO_TRE.md)
- [Hướng dẫn Grafana](docs/GRAFANA.md)
- [Báo cáo trình bày demo và đánh giá hệ thống](docs/BAO_CAO_DEMO_DANH_GIA_HE_THONG.md)
- [Kiểm thử pipeline](tests/integration/README.md)

Độ trễ demo cũ và pipeline đầy đủ là hai phép đo cho hai luồng khác nhau. Khi trình bày kết quả Q1–Q4, dùng số đo của demo mới và ghi rõ tải thử, tài nguyên, trạng thái khởi động cùng round đã đo.
