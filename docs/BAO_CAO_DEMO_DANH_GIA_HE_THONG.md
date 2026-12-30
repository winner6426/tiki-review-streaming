# BÁO CÁO TRÌNH BÀY DEMO VÀ ĐÁNH GIÁ HỆ THỐNG TIKI REVIEW STREAMING

> Cập nhật: các số đo 83,15/128,83 giây trong báo cáo này thuộc lượt gốc, được giữ để so sánh. Kết quả và cấu hình tối ưu mới nằm trong [TOI_UU_DO_TRE.md](TOI_UU_DO_TRE.md). Quá trình dựng lại downstream đã upsert timestamp Postgres của một số lượt cũ; dùng JSON bằng chứng đã chụp cho latency lịch sử, không coi truy vấn lại dữ liệu hiện tại là phép tái lập nguyên trạng lượt gốc.

**Ngày tổng hợp:** 30/12/2026.  
**Phạm vi:** pipeline Q1–Q4, PostgreSQL và Grafana trên môi trường Docker một máy.  
**Nguồn kết quả:** lượt demo đã thực hiện, đối chiếu lại bằng truy vấn chỉ đọc. Đây là báo cáo thử nghiệm hệ thống, không phải cam kết năng lực vận hành production.

## TÓM TẮT

Hệ thống tiếp nhận review từ Kafka, lưu bản gốc vào Delta Bronze, chuẩn hóa và loại trùng tại Silver, dự đoán cảm xúc bằng TF-IDF kết hợp Logistic Regression, sau đó tổng hợp cửa sổ trượt để hiển thị trên Grafana. Trong lượt demo, producer phát 3.000 review có sẵn từ kho replay với tốc độ cấu hình 20 review/giây. PostgreSQL nhận đủ 3.000 review duy nhất; 967 review đủ điều kiện được gán nhãn, 2.033 review ngắn hoặc thiếu nội dung vẫn được giữ lại. Toàn bộ 21 cửa sổ Q4 khớp kết quả tính lại bằng SQL.

Độ trễ từ timestamp Kafka đến timestamp ghi PostgreSQL có p50 là 83,15 giây và p95 là 128,83 giây. Vì vậy, kết quả chứng minh được luồng xử lý đầu cuối và tính đúng của dữ liệu trong lượt thử, đồng thời cho thấy độ trễ còn là hạn chế cần cải thiện. Chu kỳ refresh Grafana 5 giây không tương đương độ trễ đầu cuối 5 giây.

**Từ khóa:** Kafka, Spark Structured Streaming, Delta Lake, sentiment analysis, sliding window, system evaluation.

## 1. TỔNG QUAN VÀ MỤC TIÊU DEMO

### 1.1. Bài toán

Review sản phẩm gồm số sao và nội dung văn bản. Hai nguồn thông tin này có thể không thống nhất: khách hàng cho sao cao nhưng nội dung vẫn phản ánh bất mãn, hoặc cho sao thấp nhưng nội dung tích cực. Hệ thống cần vừa bảo toàn dữ liệu nhận được, vừa chuẩn hóa dữ liệu, gán nhãn nội dung và cung cấp thống kê theo thời gian tiếp nhận.

### 1.2. Mục tiêu trình bày

Buổi demo cần làm rõ bốn khả năng:

1. Dữ liệu được phát vào Kafka và tự động đi qua Q1–Q4.
2. Review ngắn hoặc thiếu nội dung vẫn được bảo toàn, đồng thời không bị gán nhãn tùy tiện.
3. Kết quả dự đoán từng review và tổng hợp cửa sổ được ghi vào PostgreSQL, sau đó hiển thị trên Grafana.
4. Số liệu đầu ra được đối chiếu và độ trễ được đo bằng dữ liệu của chính lượt chạy.

### 1.3. Phạm vi dữ liệu

Dữ liệu demo lấy từ `data/source/replay/reviews/`, là review đã thu thập trước. Producer phát lại chúng vào Kafka, giữ nội dung và số sao, đồng thời dịch `review_id` theo vòng replay để tránh trùng với các lượt trước. Đây là mô phỏng dòng sự kiện bằng dữ liệu thật đã lưu, chưa phải thu thập review mới trực tiếp từ Tiki.

Lượt được đánh giá có `replay_round = 29976265`, model `tfidf-lr-v1`; số liệu có thể kiểm tra trong [bằng chứng JSON](evidence/DEMO_HE_THONG_20261230.json) và [truy vấn SQL](evidence/DEMO_HE_THONG_20261230.sql) [2].

## 2. CƠ SỞ ĐÁNH GIÁ VÀ CÁC CHỈ TIÊU

### 2.1. Tính đầy đủ và nhất quán

Tỷ lệ hoàn tất được xác định bằng số review duy nhất đã có trong PostgreSQL chia cho số review producer báo đã gửi. Với lượt này, đầu vào đều là review hợp lệ và nguồn không được tiếp tục phát thêm trong quá trình đối chiếu.

Tại Q3, hệ thống dùng ngưỡng nội dung tối thiểu 10 ký tự sau làm sạch. Review đủ điều kiện có nhãn và điểm dự đoán; review không đủ điều kiện vẫn có dòng trong PostgreSQL nhưng các trường dự đoán để NULL. Kiểm tra tính nhất quán bao gồm đối chiếu `has_content` với trạng thái đã gán nhãn và kiểm tra xác suất thuộc `[0, 1]`.

Tại Q4, mỗi cửa sổ được tính lại từ review đã gán nhãn theo điều kiện `window_start <= ingest_ts < window_end`. So sánh gồm `n`, `n_pos`, `n_rating_pos`, `n_mismatch`, `avg_score`, thời điểm kết thúc và `last_ingest_ts`. Sai số cho phép của `avg_score` là `10^-6`.

### 2.2. Độ trễ và thông lượng

Độ trễ của review i được ước lượng như sau:

```text
L_i = updated_at_i - ingest_ts_i
```

`ingest_ts` là timestamp message Kafka; `updated_at` là timestamp PostgreSQL tạo/cập nhật khi upsert. Phép đo này mô tả thời gian tới lần ghi gần nhất trong bảng serving, chưa phải timestamp commit được instrument riêng hoặc thời điểm trình duyệt vẽ xong. Nếu retry làm thay đổi `updated_at`, giá trị này có thể tăng; log lượt demo không ghi nhận query restart.

Các phân vị p50, p95, p99 được tính trên 3.000 review đã nhận đủ. Thông lượng trung bình của cả lượt chạy được tính bằng số review chia cho khoảng từ lần tiếp nhận đầu tiên tới lần ghi review cuối cùng. Chỉ số này bao gồm thời gian khởi động các batch đầu và xử lý nốt hàng đợi; không đại diện cho năng lực tối đa ở trạng thái ổn định.

### 2.3. Tách biệt các loại kết quả

- Tỷ lệ tích cực, tiêu cực và lệch số sao mô tả đầu ra phân tích, không trực tiếp chứng minh độ chính xác của model.
- Macro-F1 trong metadata model là kết quả offline trên tập test riêng, không phải accuracy của 3.000 review demo [4].
- Benchmark trong `src/bench/` và `src/arch/` dùng các job khác. Không lấy độ trễ hoặc tốc độ cao của những job đó để kết luận cho pipeline đầy đủ sáu query đang đánh giá.

## 3. THIẾT KẾ VÀ KỊCH BẢN TRÌNH BÀY DEMO

### 3.1. Kiến trúc triển khai

```mermaid
flowchart LR
    R[Kho replay] --> P[Producer]
    P --> K[Kafka]
    K --> Q1[Q1: Bronze]
    Q1 --> B[Delta Bronze]
    K --> Q2[Q2: làm sạch và loại trùng]
    Q2 --> S[Delta Silver]
    Q2 --> E[Quarantine]
    S --> Q3[Q3: TF-IDF + LR]
    Q3 --> D[Delta Sentiment]
    Q3 --> PG[PostgreSQL tiki_reviews]
    D --> Q4[Q4: cửa sổ trượt]
    Q4 --> W[PostgreSQL live_sentiment]
    PG --> G[Grafana]
    W --> G
```

Q1 và Q2 đọc Kafka độc lập. Q3 đọc Silver và Q4 đọc Delta sentiment. Có bốn pha logic nhưng sáu query, do Q1 và Q2 đều có nhánh review và sản phẩm. Driver chạy trong container `spark-master`; executor trên worker thực hiện các tác vụ phân tán. Toàn bộ container vẫn cùng một máy vật lý [1], [3].

### 3.2. Cấu hình của lượt thử

| Thành phần | Cấu hình |
|---|---|
| Kafka | 3.9.1; một broker; hai topic chính có 6 partition/topic; replication factor 1 |
| Spark | 3.5.5; một master và một worker; worker khai báo 4 core, 2 GB bộ nhớ cho Spark |
| Bộ nhớ ứng dụng | Driver 1 GB, executor 1 GB theo `spark-defaults.conf` |
| Docker | Tổng bộ nhớ được công cụ quan sát báo khoảng 3,707 GiB |
| Delta Lake | 3.3.0; snapshot partitions cấu hình 2 |
| Trigger | 10 giây |
| Q4 | Cửa sổ dài 60 giây, trượt 10 giây; watermark 30 giây theo `ingest_ts` |
| Model | TF-IDF + Logistic Regression, `tfidf-lr-v1` |
| PostgreSQL / Grafana | PostgreSQL 16 / Grafana 11.3.0; dashboard refresh 5 giây |
| Đầu vào | 500 message sản phẩm và 3.000 review; review phát ở mức cấu hình 20 message/giây |

Thông số bộ nhớ worker ở trên là tài nguyên Spark khai báo, không phải giới hạn cgroup riêng 2 GB của container worker.

### 3.3. Chuẩn bị trước khi trình bày

Các lệnh PowerShell dưới đây chạy tại thư mục gốc dự án. Chỉ khởi động thêm pipeline khi chưa có một phiên pipeline đang chạy với cùng checkpoint.

```powershell
docker compose up -d kafka kafka-init postgres spark-master spark-worker grafana
docker compose cp data/source/replay/. spark-master:/tmp/tiki-replay
```

Terminal thứ nhất chạy ứng dụng và giữ log trên màn hình:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit src/streaming/main.py
```

Chờ đủ sáu query. Terminal thứ hai phát sản phẩm và review:

```powershell
docker compose exec -e SOURCE_REPLAY=/tmp/tiki-replay -e KAFKA_BOOTSTRAP=kafka:19092 spark-master python3 -m src.ingestion.replay_producer --what products --limit 500 --rate 100

docker compose exec -e SOURCE_REPLAY=/tmp/tiki-replay -e KAFKA_BOOTSTRAP=kafka:19092 spark-master python3 -m src.ingestion.replay_producer --limit 3000 --rate 20 --start-round 31
```

`31` chỉ là ví dụ cho lượt trình bày tiếp theo; phải chọn vòng chưa dùng. Lượt tạo ra kết quả trong báo cáo dùng vòng `29976265`. Khi đổi vòng, truy vấn đánh giá cũng phải đổi khoảng `review_id` tương ứng; gửi lại cùng vòng sẽ bị Silver loại trùng và không tạo thêm 3.000 review mới.

### 3.4. Kịch bản thuyết trình khoảng 8–10 phút

| Thời lượng | Thao tác / nội dung trình bày | Bằng chứng cần chỉ ra |
|---|---|---|
| Phút 0–1 | Nêu bài toán và phân biệt replay với crawl trực tiếp | Kho replay và sơ đồ Q1–Q4 |
| Phút 1–2 | Giới thiệu các service, mở Spark UI | Một worker, sáu streaming query |
| Phút 2–4,5 | Phát 3.000 review; quan sát pipeline xử lý | Log producer, số review và biểu đồ Grafana tăng theo các batch |
| Phút 4,5–6 | Theo dõi xử lý nốt; giải thích review không gán nhãn | Tổng review khác số review đã chấm; review ngắn vẫn được lưu |
| Phút 6–7 | Trình bày cảm xúc và review lệch số sao | Tỷ lệ tích cực, bảng nội dung cần kiểm tra; không gọi cờ lệch là lỗi model |
| Phút 7–8 | Kiểm tra Q4 và số liệu đầu cuối | Kết quả SQL và đối chiếu cửa sổ |
| Phút 8–10 | Trình bày độ trễ, giới hạn và hướng cải thiện | Bảng p50/p95/p99; giới hạn một host, một worker |

Mở [Grafana](http://localhost:3000/d/tiki-sentiment) và [Spark UI](http://localhost:4040). Trong lúc phát chọn khoảng thời gian gần nhất và bộ lọc All. Nếu mở lại để xem lượt cũ, chọn khoảng tuyệt đối **03:26–03:32 ngày 30/12/2026, giờ Việt Nam**; Last 30 minutes sẽ không hiển thị lượt demo khi nó đã diễn ra nhiều giờ trước.

Không cần Kafka UI để thực hiện kịch bản này; tại thời điểm chạy, image Kafka UI chưa tải được từ registry. Kiểm tra topic có thể dùng công cụ dòng lệnh của Kafka.

## 4. KẾT QUẢ VÀ ĐÁNH GIÁ HỆ THỐNG

### 4.1. Kết quả tiếp nhận và phân tích

| Chỉ tiêu | Giá trị | Diễn giải |
|---|---:|---|
| Review producer đã phát | 3.000 | Lượt phát hữu hạn |
| Thời gian producer báo đã chạy | Khoảng 151 giây | Bao gồm chi phí gửi và kết thúc producer |
| Review trong PostgreSQL | 3.000 | Tỷ lệ hoàn tất 100% trong lượt thử |
| `review_id` duy nhất | 3.000 | Không có dòng trùng ID trong bảng đích |
| Review được chấm | 967 (32,23%) | Nội dung đạt ngưỡng của model |
| Review không được chấm | 2.033 (67,77%) | Nội dung ngắn hoặc thiếu; vẫn lưu trong bảng review |
| Nhãn tích cực | 762 (78,80% số đã chấm) | Kết quả dự đoán, không phải nhãn kiểm chứng thủ công |
| Nhãn tiêu cực | 205 (21,20% số đã chấm) | Kết quả dự đoán |
| Review lệch số sao | 38 (3,93% số đã chấm) | Cần xem xét nội dung; chưa kết luận model hay người đánh giá sai |
| Điểm sao trung bình | 4,64/5 | Tính trên toàn bộ 3.000 review |
| Vi phạm đối chiếu `has_content` và đã chấm | 0 | Không có trường hợp lệch cổng điều kiện chấm trong dữ liệu kiểm tra |
| Vi phạm kiểm tra NULL / khoảng xác suất ở review đã chấm | 0 | Các điểm dự đoán có giá trị hợp lệ theo kiểm tra SQL |

PostgreSQL nhận đủ số review đã phát cho thấy luồng serving hoàn tất trong điều kiện thử. Sự khác biệt giữa 3.000 review nhận được và 967 review được chấm là quy tắc xử lý nội dung, không phải 2.033 review bị thất lạc [2].

Model metadata ghi nhận macro-F1 offline **0,8518** trên 4.000 mẫu test, với 100.000 mẫu train [4]. Trong dự án, nhãn dùng đánh giá offline được suy từ số sao; do đó chỉ số này cần được diễn giải trong giới hạn nhãn đó. Lượt demo không có tập nhãn thủ công để tính accuracy mới.

### 4.2. Kiểm tra tính đúng của Q4

| Nội dung đối chiếu | Mong đợi | Thực tế |
|---|---:|---:|
| Tổng lượt review trong các cửa sổ | 967 × 6 = 5.802 | 5.802 |
| Tổng lượt review tích cực | 762 × 6 = 4.572 | 4.572 |
| Tổng lượt review lệch số sao | 38 × 6 = 228 | 228 |
| Số cửa sổ được so sánh | 21 | 21 |
| Cửa sổ thiếu | 0 | 0 |
| Cửa sổ thừa | 0 | 0 |
| Cửa sổ có thống kê khác phép tính SQL | 0 | 0 |

Không chỉ kiểm tra tổng `sum(n)`, truy vấn còn tính lại từng cửa sổ theo timestamp và so sánh các trường đã nêu ở mục 2.1. Kết quả xác nhận Q4 đúng trên bộ dữ liệu của lượt demo với dung sai số thực quy định [2].

Phép nhân sáu đúng với cấu hình 60 s / 10 s và dữ liệu đã đối chiếu của lượt này. Không dùng `sum(n)` làm số review duy nhất trên dashboard. Bảng `live_sentiment` chưa có `run_id`; trong lần thu thập bằng chứng, toàn bộ `tiki_reviews` có đúng 3.000 dòng của lượt demo, nên có thể đối chiếu hai nguồn. Nếu nhiều lượt/model bị trộn chung, cần tách phạm vi trước khi áp dụng kiểm tra này.

### 4.3. Độ trễ và tiến độ hoàn tất

| Chỉ số | Giá trị |
|---|---:|
| Độ trễ nhỏ nhất tới PostgreSQL | 53,16 giây |
| Độ trễ trung bình | 89,75 giây |
| p50 | 83,15 giây |
| p95 | 128,83 giây |
| p99 | 132,80 giây |
| Độ trễ lớn nhất | 134,16 giây |
| Khoảng tiếp nhận từ review đầu đến review cuối | 149,68 giây |
| Từ review đầu vào Kafka đến lần ghi review cuối | 220,83 giây |
| Từ review đầu vào Kafka đến lần cập nhật Q4 cuối | 228,18 giây |
| Thông lượng tiếp nhận quan sát trên khoảng timestamp Kafka | Khoảng 20,04 review/giây |
| Thông lượng hoàn tất trung bình của cả lượt | Khoảng 13,58 review/giây |

Review đầu tiên có `ingest_ts` lúc **03:27:14,286**, lần ghi review cuối lúc **03:30:55,119**, và lần cập nhật Q4 cuối lúc **03:31:02,461** ngày 30/12/2026 theo UTC+7. Bằng chứng JSON lưu timestamp UTC để thuận tiện đối chiếu.

Sau review đã chấm cuối cùng vào Kafka, Q4 còn mất khoảng **79,26 giây** tới lần cập nhật cuối. Hệ thống xử lý hết lượt phát, nhưng còn một khoảng xử lý nốt đáng kể; kết quả không chứng minh hệ thống giữ được độ trễ thấp khi phát liên tục không giới hạn.

Trigger 10 giây và refresh Grafana 5 giây là các chu kỳ lập lịch/hiển thị. Một review cần chờ các query và các task xử lý, nên độ trễ đầu cuối có thể lớn hơn nhiều hai chu kỳ đó.

#### 4.3.1. Vì sao khác bản demo cũ có độ trễ 2–4 giây?

Tài liệu [DEMO.md](DEMO.md) ghi nhận bản demo tại `localhost:8501` có p50 khoảng
2,0 giây, p95 3,4 giây và p99 4,0 giây ở mức phát 100 review/giây. Đây là kết quả
được ghi từ lượt thử trước, chưa chạy lại A/B trong lần đánh giá này. Code của
bản demo và pipeline hiện tại có các khác biệt sau:

| Yếu tố | Demo `src/demo/stream_job.py` | Pipeline `src/streaming/main.py` vừa chạy |
|---|---|---|
| Đường xử lý review | Kafka → model → PostgreSQL trong một query | Kafka → Q2/Silver → Q3/model → PostgreSQL; Q1 và Q4 cùng hoạt động |
| Tổng query trong ứng dụng | Một query streaming | Sáu query review/sản phẩm cùng chia sẻ worker |
| Delta Lake | Không sử dụng | Ghi Bronze, MERGE Silver, ghi/đọc sentiment cùng các checkpoint |
| Kích hoạt micro-batch | Không đặt processing-time trigger, chạy các batch liên tiếp khi có thể | Trigger 10 giây ở từng query |
| Gom cửa sổ | Nhóm 10 giây không chồng lấn bằng pandas trên driver, sau khi đã collect batch | Cửa sổ trượt 60 giây / 10 giây bằng Spark stateful ở Q4 |
| Nạp model | Có bước chạy UDF làm nóng trước khi phát tín hiệu READY; app đợi READY mới bật producer | Lượt đo bao gồm các batch đầu chưa làm nóng model |
| Ghi PostgreSQL | Thu gom và ghi review/cửa sổ/thông tin batch trong một giao dịch trên driver | Ghi theo partition; Q3 ghi cả Delta và PostgreSQL, Q4 ghi cửa sổ riêng |
| Khoảng thống kê UI | Các review được lưu trong 30 giây gần nhất, `stored_at - sent_at` | Toàn bộ 3.000 review, `updated_at - ingest_ts` |

Hai số đo có chung ý nghĩa gần đúng là thời gian dữ liệu đi tới PostgreSQL,
nhưng đường xử lý, đầu vào và giai đoạn thống kê khác nhau. Chênh lệch mốc thời
gian đo không đủ để tự giải thích mức tăng hàng chục giây. Quan trọng hơn là
pipeline vừa chạy có nhiều công đoạn, thao tác lưu trữ và tài nguyên dùng chung.
Riêng p50/p95 ở mục 4.3 kết thúc tại lần ghi review của Q3, **không cộng thời gian
chờ Q4 tạo cửa sổ**; Q4 vẫn có thể cạnh tranh tài nguyên với các query còn lại.

Đối chiếu thêm bằng cách chia 3.000 review thành ba nhóm theo thứ tự `ingest_ts`:

| Nhóm theo thứ tự tiếp nhận | Số review | p50 (giây) | p95 (giây) |
|---|---:|---:|---:|
| 1.000 review đầu | 1.000 | 120,03 | 131,84 |
| 1.000 review giữa | 1.000 | 75,72 | 98,07 |
| 1.000 review cuối | 1.000 | 73,72 | 87,94 |

Độ trễ giảm ở cuối lượt phù hợp với việc chi phí các batch đầu có ảnh hưởng.
Tuy nhiên, ngay nhóm cuối vẫn chậm; chưa thể giải thích toàn bộ kết quả bằng
khởi động model. Các nhóm này chỉ mô tả diễn biến trong một lượt ngắn, chưa phải
phép đo steady-state sau warm-up được thiết kế riêng.

Không coi 83 giây là đặc tính cố hữu của Spark hoặc LR. Để xác định mức chi phí
của từng phần, cần đo query progress theo Q2/Q3/Q4 và chạy đối chứng cùng dữ liệu,
cùng cấu hình tài nguyên, cùng chính sách warm-up và cùng công thức độ trễ. Đặc
biệt, giảm trigger đơn thuần không giải quyết được những batch đang mất hàng
chục giây để hoàn thành.

### 4.4. Tài nguyên và ổn định trong lượt chạy

Log ghi nhận **6 lần khởi động query**, **0 dòng ERROR**, **0 cảnh báo khởi động lại query**. Tuy nhiên có **28 cảnh báo batch vượt chu kỳ trigger**, với thời gian batch lớn nhất xuất hiện trong cảnh báo là **89,13 giây** [2]. Vì vậy cần phân biệt "không có lỗi dừng query" với "đáp ứng độ trễ mong muốn".

Một mẫu `docker stats --no-stream` chụp trong buổi demo ghi nhận:

| Thành phần | Bộ nhớ quan sát | CPU quan sát |
|---|---:|---:|
| Container Spark master, gồm driver | Khoảng 1,17 GiB | Khoảng 221,57% |
| Container Spark worker | Khoảng 1,34 GiB | Khoảng 351,26% |

CPU trên 100% thể hiện tiến trình/container dùng nhiều core. Đây là **một mẫu tức thời**, không phải trung bình hoặc đỉnh tài nguyên của toàn lượt. Nó cho thấy xử lý có sử dụng nhiều tài nguyên CPU tại thời điểm quan sát, nhưng chưa đủ để xác định riêng model, shuffle, I/O hay commit Delta là nút thắt chính.

Các yếu tố có thể làm tăng độ trễ cần đo tách gồm: khởi động executor và nạp model, nhiều query dùng chung worker, thao tác MERGE, chuyển dữ liệu JVM–Python và số lượng task/commit Delta. Báo cáo không gán toàn bộ độ trễ cho model LR khi chưa có profiling.

### 4.5. Bằng chứng giao diện

![Dashboard với dữ liệu thật được phát từ kho replay](images/demo-system-overview.png)

*Hình 1. Dashboard chính sau khi pipeline xử lý lượt demo; số liệu đến từ Q3/PostgreSQL, không phải fixture giả lập dùng khi phát triển UI.*

![Review lệch và các cửa sổ Q4](images/demo-system-q4.png)

*Hình 2. Review cần xem xét và thống kê cửa sổ do Q4 ghi. Phần Q4 thể hiện toàn luồng model đang chọn, không áp dụng bộ lọc sản phẩm của các panel chính.*

Kiểm tra trình duyệt trong buổi demo không ghi nhận lỗi JavaScript hoặc lỗi truy vấn datasource. Đây là bằng chứng giao diện hoạt động trong lượt quan sát; không phải phép đo tải nhiều người dùng hay độ trễ render của trình duyệt.

### 4.6. Phạm vi đã chứng minh và chưa chứng minh

| Hạng mục | Mức bằng chứng hiện có |
|---|---|
| Luồng Kafka → Q1–Q4 → PostgreSQL → Grafana | Đã chạy đầu cuối với 3.000 review replay |
| Bảo toàn review ngắn/rỗng trong serving | Đã đối chiếu trong lượt thử |
| Thống kê Q4 | Đã đối chiếu đủ 21 cửa sổ bằng SQL |
| Chạy lại cùng batch, replay trùng ở Q1/Q2 | Có integration test riêng trước đó; xem README test [5] |
| Retry sau khi Q3 ghi Delta xong nhưng PostgreSQL lỗi | Chưa fault-injection trong lượt demo này |
| Watermark với dữ liệu cố ý đến muộn | Chưa kiểm thử đầy đủ bằng nhiều kịch bản streaming |
| Khôi phục state Q4 sau restart/crash | Chưa kiểm thử tự động đầy đủ cho lượt đánh giá này |
| Khả năng chịu tải lâu dài / mức tải cực đại | Chưa xác định; mới một lượt phát hữu hạn |
| Mở rộng lên nhiều worker/máy | Chưa đo; thực nghiệm chỉ có một worker trên một host |
| Tính chính xác ngữ nghĩa của nhãn trên review demo | Chưa có nhãn kiểm chứng thủ công |

### 4.7. Đánh giá tổng thể

Hệ thống đạt yêu cầu demo chức năng: có phân tầng dữ liệu, chạy model trong luồng, giữ review không được chấm, thống kê cửa sổ đúng trong bộ thử và hiển thị kết quả trên Grafana. Dữ liệu được xử lý bằng Spark executor thay vì đưa toàn bộ xử lý review về vòng lặp Python trên driver.

Hạn chế nổi bật là độ trễ. Với p95 gần 129 giây ở cấu hình và lượt thử này, chưa có cơ sở tuyên bố dashboard phản hồi trong vài giây. Mô tả phù hợp là **xử lý streaming theo micro-batch, cập nhật kết quả dần với độ trễ đáng kể trên môi trường thử hiện tại**.

Về độ tin cậy, checkpoint và các thao tác ghi idempotent là cơ chế đã có trong thiết kế. Hai đích ghi của Q3 không nằm trong cùng một giao dịch phân tán, nên không kết luận exactly-once xuyên suốt chỉ từ việc không có dòng trùng trong một lượt chạy. Kafka chỉ có một broker, replication factor 1; toàn hệ thống cùng một host nên chưa có khả năng dự phòng cấp cụm được kiểm chứng.

## 5. KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN

### 5.1. Kết luận sử dụng khi thuyết trình

> Trong lượt thử với 3.000 review replay ở tốc độ cấu hình 20 review/giây, hệ thống hoàn tất toàn bộ review, giữ lại cả nội dung không đủ điều kiện chấm và cho kết quả Q4 khớp với phép tính SQL trên 21 cửa sổ. Điểm cần cải thiện chính là độ trễ: p50 khoảng 83 giây và p95 khoảng 129 giây trên môi trường một worker. Kết quả này xác nhận tính khả thi của pipeline, đồng thời xác định rõ yêu cầu tối ưu và kiểm thử tiếp theo.

### 5.2. Thứ tự cải thiện đề xuất

1. **Hoàn thiện xử lý lỗi:** áp dụng `try/finally` giải phóng cache tại Q3; test lỗi giữa hai đích ghi, restart giữ checkpoint và phục hồi state Q4. Hướng dẫn chi tiết đã có trong `HUONG_DAN_CODE_3.md` và `HUONG_DAN_CODE_4.md`.
2. **Đo theo từng query:** lưu thời gian batch, lượng đầu vào, tiến độ offset, state và tài nguyên theo thời gian để xác định nút thắt, thay vì chỉ dựa vào độ trễ tổng.
3. **Benchmark ổn định:** tách giai đoạn warm-up, chạy nhiều lần ở các mức tải như 5/10/20/50 review mỗi giây, đo trong thời gian dài hơn và báo cáo cả tốc độ tăng backlog.
4. **Thử cấu hình tài nguyên có kiểm soát:** so sánh số core/worker, shuffle partitions, số file Delta và trigger. Mỗi lần thay một yếu tố để đánh giá tác động; không mặc định giảm trigger sẽ giảm độ trễ.
5. **Tăng khả năng tái lập:** lưu manifest từng lượt chạy, phạm vi ID, cấu hình và timestamp; bổ sung cách tách run/model cho dữ liệu đánh giá cửa sổ. Khi triển khai nhiều máy cần thiết kế lại lưu trữ lake dùng chung qua mạng.
6. **Đánh giá trước triển khai thực tế:** bổ sung dự phòng broker/database phù hợp, xác thực/phân quyền và kiểm thử phục hồi. Cấu hình Grafana hiện mở quyền quản trị ẩn danh phục vụ demo, chưa phù hợp để công khai ra môi trường sử dụng thực tế.

### 5.3. Câu hỏi thường gặp khi bảo vệ

| Câu hỏi | Trả lời dựa trên kết quả hiện có |
|---|---|
| Đây có phải dữ liệu mới từ Tiki không? | Đây là dữ liệu đã thu thập, được phát lại vào Kafka để mô phỏng luồng đến. |
| Vì sao chỉ chấm 967/3.000 review? | Model chỉ chấm nội dung dài ít nhất 10 ký tự; 2.033 review còn lại vẫn được lưu. |
| Có 38 review lệch nghĩa là model sai 38 lần? | Chưa thể kết luận; đó là các trường hợp mâu thuẫn mạnh với số sao, cần kiểm tra thủ công. |
| Tại sao trigger 10 giây mà p95 gần 129 giây? | Trigger là chu kỳ mục tiêu; các query phải chờ và thực thi nhiều công đoạn, trong log có batch vượt chu kỳ. |
| Hệ thống có xử lý phân tán không? | Spark phân phối task tới executor; thực nghiệm hiện chỉ một worker và cùng một host, chưa chứng minh mở rộng nhiều máy. |
| Có mất dữ liệu không? | Lượt demo nhận đủ 3.000 review và Q4 khớp đối chiếu; chưa thể suy rộng thành bảo đảm không mất dữ liệu ở mọi tình huống sự cố. |

## TÀI LIỆU VÀ BẰNG CHỨNG THAM CHIẾU

[1] Mã nguồn dự án, [docker-compose.yml](../docker-compose.yml) và [spark-defaults.conf](../infra/spark/spark-defaults.conf), cấu hình triển khai và tài nguyên, 2026.

[2] Dữ liệu lượt demo, [DEMO_HE_THONG_20261230.json](evidence/DEMO_HE_THONG_20261230.json), [truy vấn đối chiếu SQL](evidence/DEMO_HE_THONG_20261230.sql) và [log pipeline](evidence/DEMO_HE_THONG_20261230_LOG.txt), thu thập/đối chiếu ngày 30/12/2026.

[3] Mã nguồn xử lý, [bronze.py](../src/streaming/bronze.py), [silver.py](../src/streaming/silver.py), [sentiment.py](../src/streaming/sentiment.py), [windows.py](../src/streaming/windows.py), 2026.

[4] Model pipeline, [lr.json](../data/models/lr.json), metadata huấn luyện ngày 27/12/2026; [BAO_CAO_MODEL_STREAMING.md](BAO_CAO_MODEL_STREAMING.md), diễn giải benchmark và giới hạn nhãn theo sao.

[5] Kiểm thử trước đó, [tests/integration/README.md](../tests/integration/README.md); hướng dẫn UI, [GRAFANA.md](GRAFANA.md). Các test này không được chạy lại chỉ để tạo báo cáo.

**Tái lập phép đo trên dữ liệu còn lưu của đúng lượt demo:**

```powershell
docker compose cp docs/evidence/DEMO_HE_THONG_20261230.sql postgres:/tmp/tiki-system-evaluation.sql
docker compose exec -T postgres psql -U tiki -d tiki -X -q -t -A -v ON_ERROR_STOP=1 -f /tmp/tiki-system-evaluation.sql
```

Truy vấn chỉ đọc các bảng đang có. Không cần phát lại review hoặc khởi chạy thêm một pipeline để lấy lại thống kê.
