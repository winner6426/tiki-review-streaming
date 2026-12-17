# Thiết kế pipeline: Tiki Reviews — Kafka → Spark (+ model ML) → Delta + Postgres → Grafana

Tài liệu này mô tả từng bước của pipeline xử lý review Tiki theo thời gian thực. Ở mỗi bước có giải thích **vì sao chọn cách làm đó**, **lợi / hại**, và **trade-off** so với các phương án khác.

Hạ tầng theo `docker-compose.yml`: Kafka 3.9.1 (KRaft, 1 broker), Spark 3.5.5 standalone (1 master + worker), Delta Lake 3.3, PostgreSQL 16, Grafana 11.3.

Thay đổi chính so với bản thiết kế trước:
- **Model sentiment chạy ngay trong luồng streaming** và là model ML cổ điển (TF-IDF + Logistic Regression), không dùng model deep learning. Lý do nằm ở mục 5, dựa trên kết quả benchmark trong `data/bench/RESULTS.md`.
- **Có thêm một query tổng hợp theo cửa sổ thời gian** (Q4). Kết quả hiện trên Grafana, tự refresh vài giây một lần.
- Lưu trữ dùng **Delta Lake** (không dùng Parquet thuần). Topic có **6 partition**. Dashboard là **Grafana** (không dùng Metabase).

Phần code chưa viết được liệt kê theo từng file ở [`TODO_CODE.md`](TODO_CODE.md).

---

## Mục lục

0. [Tổng quan kiến trúc](#0-tổng-quan-kiến-trúc)
1. [Nguồn dữ liệu](#1-nguồn-dữ-liệu)
2. [Kafka — tầng đệm sự kiện](#2-kafka--tầng-đệm-sự-kiện)
3. [Spark Structured Streaming — xử lý](#3-spark-structured-streaming--xử-lý)
4. [Lưu trữ — Delta Lake + Postgres](#4-lưu-trữ--delta-lake--postgres)
5. [Sentiment: model ML trong luồng streaming](#5-sentiment-model-ml-trong-luồng-streaming)
6. [Tổng hợp theo cửa sổ và hiển thị realtime](#6-tổng-hợp-theo-cửa-sổ-và-hiển-thị-realtime)
7. [Vận hành, lỗi và phục hồi](#7-vận-hành-lỗi-và-phục-hồi)
8. [Lộ trình triển khai](#8-lộ-trình-triển-khai)
9. [Bảng tổng hợp trade-off](#9-bảng-tổng-hợp-trade-off)

---

## 0. Tổng quan kiến trúc

```
 NGUỒN (giả lập)                                   PIPELINE
 raw/ ─prepare─▶ replay/ ─replay_producer─▶ Kafka tiki.reviews.raw (6p, key=product_id)
                                                  │
 ┌────────────────────────────────────────────────┼─────────────────────────────────────────────┐
 │ Spark Structured Streaming (1 ứng dụng, 4 query, trigger 10 giây)                            │
 │                                                ▼                                             │
 │  Q1 BRONZE   Kafka ──────────────────────────────────▶ Delta bronze/reviews (message gốc)    │
 │  Q2 SILVER   Kafka → parse → làm sạch → MERGE ───────▶ Delta silver/reviews                  │
 │                         └─ message lỗi ──────────────▶ Delta quarantine/reviews              │
 │  Q3 SENTIMENT  silver (readStream) → model LR ──┬────▶ Delta sentiment/reviews               │
 │                                                 └────▶ Postgres tiki_reviews (upsert)        │
 │  Q4 WINDOW   sentiment/reviews (readStream) → window 1 phút, trượt 10 giây                   │
 │                                                 └────▶ Postgres live_sentiment (upsert)    │
 └──────────────────────────────────────────────────────────────────────────────────────────────┘
                                                  │
     Spark batch định kỳ: silver + sentiment → gold (Delta) → Postgres gold_*
                                                  │
                         Postgres (bảng + view) ──▶ Grafana (refresh 5–10 giây)
```

### Vì sao kiến trúc này (Kappa) chứ không phải Lambda?

| | **Kappa** (chọn) | Lambda |
|---|---|---|
| Ý tưởng | Một luồng streaming duy nhất. Muốn xử lý lại thì replay từ Kafka hoặc bronze | Hai nhánh song song: batch (chính xác) + speed layer (nhanh) |
| Lợi | Chỉ một bộ logic làm sạch và một model, dễ hiểu, dễ demo | Batch layer tính lại toàn bộ được, rất chính xác |
| Hại | Muốn tính lại lịch sử dài phải replay | **Viết logic 2 lần** (batch + stream), dễ lệch nhau |
| Hợp với dự án? | Có. Model ML đủ nhanh để chạy ngay trong luồng (mục 5) | Không. Không có phép tính nào quá nặng tới mức phải tách nhánh batch |

Vẫn có job batch tính gold, nhưng job này **đọc kết quả của stream** (silver và sentiment), không xử lý lại dữ liệu thô bằng logic khác, nên vẫn là Kappa.

---

## 1. Nguồn dữ liệu

### 1.1. API Tiki

Nguồn là API nội bộ của web Tiki (không có tài liệu, không cần API key):

| Endpoint | Dùng để |
|---|---|
| `GET /api/personalish/v1/blocks/listings?category=..&page=..&limit=40` | Phát hiện sản phẩm trong danh mục |
| `GET /api/v2/products/{id}` | Thông tin sản phẩm: giá, brand, discount |
| `GET /api/v2/reviews?product_id=..&sort=id\|desc&page=..&limit=20` | Review, sắp xếp **mới nhất trước** |

Giới hạn request và cách nhận diện bị chặn: xem `NOTE.md`.

### 1.2. Backfill + replay thay cho cào thời gian thực

Nguồn thật quá thưa (khoảng 1 review mới mỗi ngày cho 87 sản phẩm) và bị WAF chặn khi vượt khoảng 300 request/phút. Vì vậy dữ liệu được cào trước một lần, rồi **phát lại** vào Kafka với tốc độ chỉnh được:

```
backfill.py (1 lần) ─▶ data/source/raw/ ─prepare.py─▶ data/source/replay/ (Parquet, sắp theo created_at)
                                                         │
                                       replay_producer.py --rate 300 ─▶ Kafka
```

- Dữ liệu vẫn là **review thật**, chỉ thời điểm đến pipeline là giả lập.
- `--rate` chỉnh được nên dễ đo throughput và độ trễ ở nhiều mức tải.
- Mỗi vòng replay cộng `round × 10^10` vào `review_id` để vòng sau không bị MERGE coi là trùng (đã có `ROUND_OFFSET` trong `replay_producer.py`).

Crawler tăng dần theo `review_id` với `sort=id|desc` (mỗi chu kỳ chỉ tốn khoảng 1 request cho mỗi sản phẩm) vẫn là hướng mở rộng nếu muốn nối nguồn thật. Nó gửi vào cùng topic và cùng hợp đồng dữ liệu nên phần sau Kafka không phải sửa.

### 1.3. Hợp đồng dữ liệu của message

Định nghĩa duy nhất ở `src/common/schema.py`, dùng chung cho producer và Spark:

```json
{
  "review_id": 19732262, "product_id": 123836523, "rating": 5,
  "title": "Cực kì hài lòng", "content": "...", "thank_count": 0, "comment_count": 0,
  "created_at": 1705502788, "purchased": true, "purchased_at": 1705400000,
  "customer_hash": "9f2c…",
  "crawled_at": 1793428800, "source": "replay", "replay_round": 0, "schema_version": 1
}
```

**Quyền riêng tư:** không gửi `customer_name`. `customer_id` được hash (`sha256(salt + id)`) ngay trong `prepare.py`, trước khi vào Kafka.

**Gửi dữ liệu thô, không làm sạch ở producer:** logic làm sạch nằm ở **một chỗ** (Spark). Sửa logic thì replay từ bronze, không phải chạy lại producer.

---

## 2. Kafka — tầng đệm sự kiện

### 2.1. Tại sao cần Kafka? Sao không ghi thẳng producer → Postgres?

| | Có Kafka | Không có Kafka |
|---|---|---|
| Producer và Spark phụ thuộc nhau? | **Không.** Spark tắt thì message vẫn nằm trong Kafka, bật lại đọc tiếp | Có. DB chết thì producer phải tự retry hoặc mất dữ liệu |
| Replay | Đọc lại từ offset bất kỳ trong thời gian retention | Không replay được |
| Nhiều consumer | Thêm job mới đọc cùng topic mà không ảnh hưởng job cũ | Phải sửa producer |
| Chi phí | Thêm một hệ thống phải vận hành, tốn khoảng 0,5–1 GB RAM | Đơn giản hơn |

### 2.2. Thiết kế topic

| Topic | Partition | Key | Nội dung |
|---|---|---|---|
| `tiki.reviews.raw` | 6 | `product_id` | Review thô |
| `tiki.products.raw` | 6 | `product_id` | Snapshot thông tin và giá sản phẩm |

Topic do service `kafka-init` trong `docker-compose.yml` tạo, retention 72 giờ (`retention.ms=259200000`).

**Tại sao key = `product_id`?**
- ✅ Review của cùng một sản phẩm vào cùng một partition nên **giữ được thứ tự** theo sản phẩm.
- ❌ **Lệch tải (skew):** sản phẩm nhiều review làm một partition nặng hơn. Ở quy mô này không đáng kể, nên **ưu tiên giữ thứ tự**.

**Tại sao 6 partition?**
- Số partition là **giới hạn trên của độ song song** khi Spark đọc (mỗi partition tương ứng một task).
- 6 đủ để thêm worker khi đo benchmark mà không phải tạo lại topic. Tăng partition thì dễ (nhưng làm đổi cách phân key), giảm thì không được.

**Tại sao `replication-factor 1`?** Chỉ có 1 broker. Broker chết là **mất dữ liệu chưa xử lý**. Production cần tối thiểu 3 broker, `replication-factor=3`, `min.insync.replicas=2`. Đây là trade-off chấp nhận được vì là môi trường demo, ghi rõ trong báo cáo.

**Tại sao retention 72 giờ?** Kafka là bộ đệm, lưu trữ lâu dài là việc của bronze. 3 ngày đủ để sửa lỗi Spark và đọc lại, lâu hơn thì tốn ổ đĩa Docker.

### 2.3. Định dạng message: JSON hay Avro/Protobuf?

| | **JSON** (chọn) | Avro + Schema Registry |
|---|---|---|
| Dễ đọc / debug | ✅ Xem trực tiếp bằng Kafka UI | ❌ Dạng nhị phân |
| Kích thước | ❌ Lớn hơn khoảng 2–3 lần | ✅ Gọn |
| Kiểm soát schema | ❌ Producer gửi sai thì consumer mới phát hiện | ✅ Schema Registry chặn ngay |
| Hạ tầng | ✅ Không thêm gì | ❌ Thêm container |

Chọn JSON, tự quản lý schema bằng `schema_version` và `schema.py`, message sai schema vào quarantine (mục 3.3).

### 2.4. Cấu hình producer

```python
KafkaProducer(
    bootstrap_servers=config.KAFKA_BOOTSTRAP,
    key_serializer=lambda k: str(k).encode(),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    acks="all", retries=5, linger_ms=20, compression_type="gzip",
)
```

| Tham số | Lợi | Hại |
|---|---|---|
| `acks="all"` | Không mất message khi broker nhận xong | Chậm hơn `acks=1` một chút |
| `retries=5` | Tự gửi lại khi lỗi mạng | **Có thể gửi trùng**, nên downstream phải dedupe (mục 3.5) |
| `linger_ms` + gzip | Gửi theo lô, tăng throughput | Thêm vài chục ms độ trễ, không đáng kể |

Không gọi `.get()` sau mỗi `send` (biến gửi bất đồng bộ thành đồng bộ, rất chậm). Chỉ `flush()` ở cuối.

**Ngữ nghĩa giao nhận: at-least-once.** Message có thể trùng nhưng không mất. Dedupe ở downstream là bắt buộc.

---

## 3. Spark Structured Streaming — xử lý

### 3.1. Tại sao Spark Structured Streaming?

| | **Spark SS** (chọn) | Apache Flink | Python consumer tự viết |
|---|---|---|---|
| Mô hình | Micro-batch (độ trễ khoảng giây) | Từng sự kiện (khoảng ms) | Tùy |
| Batch + stream cùng API | ✅ | Có, Python yếu hơn | ❌ |
| Checkpoint / phục hồi | ✅ Có sẵn | ✅ | ❌ Tự viết |
| Chạy model Python trong luồng | ✅ `pandas_udf` (Arrow, theo lô) | PyFlink, ít tài liệu | Dễ nhưng không phân tán |
| Ghi Delta, `MERGE` | ✅ Đầy đủ | Hạn chế | ❌ |

Benchmark cho thấy độ trễ tối thiểu của một micro-batch khoảng 1,5–2 giây (chi phí cố định của Spark, không phải do model). Với dashboard refresh 5–10 giây thì mức này đủ dùng.

### 3.2. Cấu trúc: một ứng dụng, bốn query

```python
spark.streams.awaitAnyTermination()   # chạy cả 4 query trong cùng 1 spark-submit (src/streaming/main.py)
```

| Query | Nguồn → Đích | Cách ghi | Ngữ nghĩa |
|---|---|---|---|
| Q1 Bronze | Kafka → `bronze/reviews` | Delta streaming sink (append) | **Exactly-once** |
| Q2 Silver | Kafka → parse, làm sạch → `silver/reviews` (+ `quarantine/reviews`) | `foreachBatch` + Delta `MERGE` (chỉ insert) | Exactly-once về kết quả (MERGE theo khóa nên chạy lại batch không sinh trùng) |
| Q3 Sentiment | `silver/reviews` (readStream) → model LR → `sentiment/reviews` + Postgres `tiki_reviews` | `foreachBatch`: Delta append có `txnVersion` + upsert Postgres | Hiệu quả như exactly-once (idempotent) |
| Q4 Window | `sentiment/reviews` (readStream) → `window()` → Postgres `live_sentiment` | `outputMode("update")` + `foreachBatch` upsert | Hiệu quả như exactly-once (upsert theo `window_start`) |

**Tại sao tách nhiều query thay vì một `foreachBatch` làm tất cả?**
- ✅ Model hoặc Postgres có sự cố thì **chỉ Q3/Q4 dừng**, bronze và silver vẫn ghi đều.
- ✅ Mỗi query có checkpoint riêng. Sửa Q4 (đổi độ dài cửa sổ) chỉ phải xóa checkpoint Q4, không phải chạy lại model.
- ❌ Q1 và Q2 cùng đọc Kafka hai lần. Không đáng kể ở quy mô này.
- ❌ Dữ liệu đi qua nhiều chặng (Kafka → silver → sentiment → window), mỗi chặng cộng thêm khoảng một trigger. Xem mục 6.4 về độ trễ.
- ❌ 4 query chạy cùng lúc cần nhiều core: nên đặt `SPARK_WORKER_CORES` từ 4 và `spark.scheduler.mode FAIR` để các query chia nhau tài nguyên.

### 3.3. Đọc Kafka và parse

```python
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:19092")
       .option("subscribe", "tiki.reviews.raw")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 50000)
       .option("failOnDataLoss", "false")
       .load())

parsed = raw.select(
    F.col("value").cast("string").alias("json"),
    F.col("timestamp").alias("ingest_ts"),         # thời điểm message vào Kafka
    "partition", "offset",
).withColumn("r", F.from_json("json", REVIEW_DDL))
```

| Tham số | Vì sao | Trade-off |
|---|---|---|
| `startingOffsets=earliest` | Lần đầu đọc toàn bộ dữ liệu đang có trong topic | Chỉ có tác dụng lần đầu, sau đó Spark đọc offset từ checkpoint |
| `maxOffsetsPerTrigger` | **Chống quá tải** khi có backlog lớn | Nhỏ quá thì nhiều batch nhỏ, lớn quá thì một batch có thể tràn RAM |
| `failOnDataLoss=false` | Message hết hạn retention trước khi Spark đọc thì vẫn chạy tiếp | ❌ Mất dữ liệu một cách im lặng, phải theo dõi log |
| Giữ `ingest_ts` | **Cột thời gian dùng cho watermark và cửa sổ ở Q4** (mục 6.1) | — |
| Giữ `partition`, `offset` | Truy vết bản ghi đến từ message nào | Tốn thêm vài byte |

**Quarantine:** `from_json` trả về `null` khi JSON hỏng. Thiếu `review_id`/`product_id` hoặc `rating` ngoài 1–5 cũng coi là lỗi. Những dòng này ghi vào `quarantine/reviews` cùng chuỗi JSON gốc, **không xóa**, để còn điều tra.

### 3.4. Làm sạch

Đặt các hàm thuần trong `src/streaming/transforms.py` để **viết unit test được** mà không cần Kafka.

| Bước | PySpark | Ghi chú |
|---|---|---|
| Thời gian | `F.timestamp_seconds("created_at")` | API luôn trả unix giây |
| Bỏ thẻ HTML | `regexp_replace(c, "<[^>]+>", " ")` | |
| Khoảng trắng | `trim(regexp_replace(c, "\\s+", " "))` | |
| **Emoji** | ⚠️ **Giữ lại** | Model LR dùng emoji làm đặc trưng (mục 5.2). Bản thiết kế cũ bỏ emoji, nay không bỏ nữa |
| Lọc rating 1–5 | Thuộc bước kiểm tra hợp lệ, sai thì vào quarantine | |
| Review ngắn | ⚠️ **Không xóa.** Thêm cờ `has_content = content_len >= 10` | Xem bên dưới |
| Thêm cột | `review_month`, `content_len`, `sentiment_by_rating` | |

**Tại sao không xóa review không có nội dung?**
- Phần lớn review chỉ có số sao. Xóa đi thì **thống kê rating bị sai lệch**.
- Thêm cờ `has_content`: model chỉ chạy trên dòng `has_content = true`, phân tích rating thì dùng toàn bộ.
- Ngưỡng 10 ký tự trùng với ngưỡng đã dùng khi train và benchmark model (`build_dataset.py`).
- Nguyên tắc: **silver giữ đủ dữ liệu, mỗi bài toán tự lọc theo nhu cầu.**

**`sentiment_by_rating` ở silver, nhãn của model thì không:** `sentiment_by_rating` là quy tắc cố định (1–2 sao → negative, 3 → neutral, 4–5 → positive), không bao giờ đổi. Nhãn của model là *suy đoán* và sẽ đổi khi đổi model, nên để ở bảng riêng (mục 5.5).

### 3.5. Khử trùng (dedupe)

Bản ghi trùng có thể đến từ: producer retry, replay lại cùng một vòng, hoặc Spark chạy lại một batch.

```python
def merge_batch(batch_df, batch_id):
    good = clean(batch_df.filter("valid")).dropDuplicates(["review_id"])   # trùng TRONG batch
    (DeltaTable.forPath(spark, SILVER_REVIEWS).alias("t")
        .merge(good.alias("s"), "t.review_id = s.review_id")               # trùng GIỮA các batch
        .whenNotMatchedInsertAll()
        .execute())
```

| Lớp | Cơ chế | Bắt được |
|---|---|---|
| Trong batch | `dropDuplicates(["review_id"])` | Hai bản giống nhau trong cùng micro-batch. **Bắt buộc**, vì MERGE chỉ có `whenNotMatchedInsert` sẽ chèn cả hai |
| Silver | `MERGE` theo `review_id` | **Mọi bản trùng** với dữ liệu đã có, không giới hạn thời gian (khác `dropDuplicatesWithinWatermark` chỉ nhớ trong một khoảng) |
| Postgres | `PRIMARY KEY` + `ON CONFLICT` | Lớp bảo vệ cuối |

**MERGE chỉ có `whenNotMatchedInsert` (chỉ chèn, không sửa).** Delta ghi MERGE kiểu này thành các file mới, không viết lại file cũ, nên Q3 đọc `silver/reviews` bằng `readStream` bình thường được. Nếu sau này thêm `whenMatchedUpdate` (cập nhật review bị sửa) thì Q3 phải chuyển sang đọc Change Data Feed.

❌ MERGE phải đọc khóa của bảng đích, nên chậm dần khi silver lớn. Ở vài triệu dòng vẫn ổn. Nếu chậm thì thêm điều kiện cắt tỉa (ví dụ theo `review_month`) vào điều kiện MERGE.

### 3.6. Trigger và checkpoint

```python
.trigger(processingTime="10 seconds")
.option("checkpointLocation", f"{CHECKPOINTS}/silver_reviews")
```

**Tại sao trigger 10 giây (bản trước là 1 phút)?**
- Dashboard cần thấy dữ liệu mới sau vài chục giây. Dữ liệu đi qua 3 query nối nhau, nếu mỗi query 1 phút thì cửa sổ trên Grafana trễ vài phút.
- ❌ Trigger ngắn sinh **nhiều file nhỏ**: mỗi batch có dữ liệu ghi ra ít nhất một file. Bù lại bằng job `maintenance.py` chạy `OPTIMIZE` định kỳ (mục 4.4).
- Trigger chỉnh qua `config.TRIGGER`, nên khi chỉ cần nạp dữ liệu (không demo realtime) có thể đặt lại 1 phút.

**Checkpoint** lưu offset đã đọc, state của cửa sổ (Q4) và tiến độ đọc Delta (Q3, Q4). Mỗi query **bắt buộc có một thư mục checkpoint riêng**. Khi đổi logic theo cách không tương thích (đổi schema, đổi độ dài cửa sổ) phải xóa checkpoint của query đó.

---

## 4. Lưu trữ — Delta Lake + Postgres

### 4.1. Tại sao lưu ở hai nơi?

| | Delta Lake | Postgres |
|---|---|---|
| Vai trò | Lưu **toàn bộ lịch sử**, nguồn để replay và phân tích nặng | Phục vụ **truy vấn nhanh** cho Grafana |
| Kiểu truy vấn | Quét nhiều dòng, ít cột | Lấy ít dòng theo khóa hoặc theo thời gian, có index |
| Cập nhật dòng | `MERGE` được, nhưng tốn chi phí | ✅ UPSERT rẻ |
| Grafana đọc trực tiếp? | Không | ✅ Có datasource sẵn |

### 4.2. Data lake theo mô hình Medallion

```
/data/lake/
├── bronze/reviews/        ingest_date=YYYY-MM-DD/   message gốc từ Kafka (+ partition, offset)
├── silver/reviews/        review_month=YYYY-MM/     đã làm sạch, không trùng (MERGE)
├── silver/products/                                 lịch sử giá
├── quarantine/reviews/                              message lỗi
├── sentiment/reviews/                               kết quả model: review_id, nhãn, score, model_name
├── gold/product_daily/                              tổng hợp theo sản phẩm, ngày
├── gold/brand_monthly/                              tổng hợp theo brand, tháng
└── _checkpoints/<tên query>/
```

| Tầng | Lợi | Nếu bỏ |
|---|---|---|
| **Bronze** | Sửa logic làm sạch thì đọc lại từ bronze, không phải chạy lại nguồn | Sai logic là mất dữ liệu gốc |
| **Silver** | Một nguồn dữ liệu sạch duy nhất | Mỗi phân tích tự làm sạch lại |
| **Sentiment** | Replay hoặc mất Postgres thì **không phải chạy lại model**. Lưu được nhiều phiên bản model để so sánh | Kết quả model chỉ còn ở Postgres |
| **Gold** | Kết quả tổng hợp nặng (join + groupBy toàn bộ lịch sử), dashboard đọc nhanh | Postgres phải tự tính, vừa nặng vừa ảnh hưởng dashboard |

### 4.3. Phân vùng (partitionBy)

| Bảng | Partition theo | Vì sao |
|---|---|---|
| Bronze | `ingest_date` | Truy vấn thường gặp là "đọc lại dữ liệu đến ngày X" |
| Silver | `review_month` | Phân tích hay lọc theo thời gian viết review. Chia theo ngày thì dữ liệu từ 2013 tạo ra hàng nghìn thư mục nhỏ |
| Sentiment | Không | Bảng hẹp (vài cột), không cần |

Không partition theo `product_id`: quá nhiều giá trị, sinh quá nhiều thư mục.

### 4.4. Gom file nhỏ: `OPTIMIZE` + `VACUUM`

Trigger 10 giây sinh nhiều file nhỏ. Job `src/batch/maintenance.py` chạy định kỳ (ví dụ mỗi ngày):

```python
t = DeltaTable.forPath(spark, path)
t.optimize().executeCompaction()   # gom file nhỏ thành file lớn
t.vacuum(168)                      # xóa file cũ hơn 7 ngày không còn được tham chiếu
```

`OPTIMIZE` không đổi dữ liệu (commit có `dataChange=false`), nên Q3 và Q4 đang đọc stream không bị ảnh hưởng.

### 4.5. Postgres — schema và upsert

```sql
CREATE TABLE IF NOT EXISTS tiki_reviews (
    review_id           BIGINT PRIMARY KEY,
    product_id          BIGINT NOT NULL,
    rating              SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    content             TEXT,
    has_content         BOOLEAN,
    created_at          TIMESTAMP NOT NULL,
    purchased_at        TIMESTAMP,
    customer_hash       TEXT,
    sentiment_by_rating TEXT,
    predicted_sentiment TEXT,         -- 'positive' / 'negative'; NULL nếu không có nội dung
    sentiment_score     REAL,         -- xác suất tích cực 0..1
    is_mismatch         BOOLEAN,
    model_name          TEXT,
    crawled_at          TIMESTAMP,
    ingest_ts           TIMESTAMP,    -- thời điểm vào Kafka
    updated_at          TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS live_sentiment (
    window_start   TIMESTAMP PRIMARY KEY,
    window_end     TIMESTAMP NOT NULL,
    n              INT,               -- số review có nội dung trong cửa sổ
    n_pos          INT,               -- model đoán tích cực
    avg_score      REAL,
    n_rating_pos   INT,               -- 4–5 sao
    n_mismatch     INT,
    last_ingest_ts TIMESTAMP,         -- review mới nhất trong cửa sổ, dùng để đo độ trễ
    updated_at     TIMESTAMP DEFAULT now()
);
```

Câu lệnh đầy đủ (gồm bảng gold và index) nằm trong `TODO_CODE.md`, phần `infra/postgres/init.sql`.

**Upsert bằng `psycopg2` trong `foreachBatch`.** JDBC writer của Spark chỉ có `append`/`overwrite`, không có upsert. Mỗi partition của batch tự mở kết nối và chạy `INSERT ... ON CONFLICT DO UPDATE` theo lô:

```python
def write_part(rows):
    conn = psycopg2.connect(...)
    with conn, conn.cursor() as cur:
        execute_values(cur, "INSERT INTO t (...) VALUES %s ON CONFLICT (key) DO UPDATE SET ...", rows)
    conn.close()

df.foreachPartition(write_part)
```

| Lựa chọn | Lợi | Hại |
|---|---|---|
| `psycopg2` + `foreachPartition` (chọn) | Ghi song song từ các executor, mỗi batch một lệnh SQL, không cần bảng staging. `psycopg2` đã có trong image (đã dùng ở benchmark) | Phải tự viết hàm upsert |
| JDBC vào staging rồi `INSERT ... SELECT` | Chỉ dùng API của Spark | Ghi 2 lần, phải gọi SQL qua JVM |
| `ON CONFLICT DO UPDATE` | Chạy lại batch cho kết quả như cũ (idempotent). Cửa sổ ở Q4 được cập nhật dần | Ghi nhiều hơn `DO NOTHING` |

---

## 5. Sentiment: model ML trong luồng streaming

### 5.1. Vì sao dùng model ML cổ điển, không dùng deep learning

Đã benchmark 7 model ngay trong Spark Structured Streaming trên máy dev (i5-10210U, không GPU, Docker khoảng 3,7 GB RAM). Đo độ trễ từ lúc gửi vào Kafka tới lúc kết quả cửa sổ nằm trong Postgres. Chi tiết: `data/bench/RESULTS.md`.

| Model | macro-F1 (so với nhãn suy từ sao) | review/s trên 1 core | Chạy streaming |
|---|---|---|---|
| PhoBERT (wonrax) | 0,839 | 3,2 | p99 171 s ngay ở 2 review/s |
| PhoBERT int8 | 0,854 | 7,3 | 2 review/s: p99 32 s. 5 review/s: không theo kịp (188/300) |
| ViSoBERT (5CD-AI) | 0,826 | 5,1 | p99 85 s ở 2 review/s |
| DistilBERT đa ngôn ngữ | 0,652 | 10,2 | Quá tải từ 10 review/s |
| **TF-IDF + LR** (có làm sạch teencode) | **0,850** | **khoảng 4.000** | **100 review/s: 6000/6000, p50 2,2 s, p95 4,2 s, p99 5,1 s** |
| TF-IDF + SVM | 0,829 | khoảng 3.600 | 100 review/s: p99 3,4 s |
| TF-IDF + NB | 0,835 | khoảng 11.000 | 100 review/s: p99 3,9 s |

F1 và tốc độ ở bảng trên đo trên cùng 500 review của tập test, 1 core, cho mọi model.

Kết luận:
- **Độ chính xác ngang nhau**, khoảng 0,83–0,85 macro-F1. Review Tiki thường ngắn và dùng từ thể hiện cảm xúc rõ ("tốt", "tệ", "giao nhanh"), nên đếm từ có trọng số đã đủ.
- **Tốc độ chênh khoảng 1.000 lần.** Model DL không theo kịp ngay cả ở vài review/giây trên CPU. Model ML dư sức ở 100 review/giây, độ trễ gần như chỉ còn chi phí cố định của micro-batch.
- Model DL còn tốn 350–600 MB RAM cho mỗi Python worker và mất 20–100 giây để nạp. Trên máy này, PhoBERT int8 đã làm crash Python worker vì hết RAM.

Lưu ý khi ghi báo cáo: F1 đo **độ khớp với nhãn suy từ số sao**, không phải độ chính xác thật (nhãn sao bị nhiễu, ví dụ 5 sao nhưng nội dung chê). Mỗi cấu hình streaming chỉ đo một lần.

### 5.2. Model được chọn: TF-IDF + Logistic Regression

```
content ─▶ textnorm.clean_emoji ─▶ TF-IDF (1–2 gram âm tiết, 200k đặc trưng) ─▶ LogisticRegression(C=10, class_weight="balanced")
            NFC, chữ thường, bỏ URL/SĐT,                                        ─▶ score = P(tích cực)
            teencode → chữ chuẩn ("sp" → "sản phẩm",
            "k" → "không"), giữ emoji thành token
```

| | |
|---|---|
| Dữ liệu train | 100.000 review có nội dung, lấy từ các sản phẩm **khác hẳn** tập test (`build_dataset.py --train`) |
| Nhãn | 4–5 sao = tích cực, 1–3 sao = không tích cực |
| Dò tham số | C ∈ {1, 4, 10} trên validation tách theo sản phẩm. Chọn C = 10 |
| Tiền xử lý | Theo `clean_text` của repo social-media-sentiment-analysis- (từ điển teencode 532 cặp), có sửa thêm để giữ emoji. Trên đủ 4.000 review test: macro-F1 0,8435 → 0,8518, khoảng tin cậy bootstrap 95% của mức tăng là [+0,0004; +0,0153] |
| Kích thước | khoảng 6 MB (`lr.joblib`), nạp khoảng 2,5 giây, khoảng 60 MB RAM mỗi worker |

**Tại sao LR mà không phải SVM hay NB?**
- LR cho ra **xác suất thật**, nên cột `sentiment_score` có nghĩa và dùng được để đặt ngưỡng `is_mismatch`. SVM chỉ có khoảng cách tới siêu phẳng, phải tự quy về 0–1.
- LR có F1 cao nhất sau khi thêm bước làm sạch. NB nhanh nhất nhưng kém nhất.
- Dễ giải thích trong báo cáo: xem trọng số để biết từ nào kéo về phía tiêu cực.

**Bước làm sạch nằm trong pipeline sklearn** (`FunctionTransformer`), nên trong luồng streaming chỉ cần đưa `content` thô vào là được làm sạch đúng như lúc train. Không lo hai nơi làm sạch khác nhau.

### 5.3. Các cột sentiment

| Cột | Cách tính | Áp dụng cho | Lưu ở |
|---|---|---|---|
| `sentiment_by_rating` | 1–2 → negative, 3 → neutral, 4–5 → positive | **Mọi review** | silver, Postgres |
| `predicted_sentiment` | `score >= 0,5` → positive, ngược lại negative | Chỉ review `has_content` | sentiment, Postgres |
| `sentiment_score` | Xác suất tích cực của LR | Chỉ review `has_content` | sentiment, Postgres |
| `is_mismatch` | Model rất chắc ngược với số sao: 4–5 sao mà `score ≤ 0,2`, hoặc 1–2 sao mà `score ≥ 0,8` | Chỉ review `has_content` | sentiment, Postgres |
| `model_name` | Ví dụ `tfidf-lr-v1` | | sentiment, Postgres |

Model là **2 lớp** (tích cực / không tích cực) vì nhãn train suy từ sao, mà lớp 3 sao rất ít và rất nhiễu. Nếu cần 3 lớp thì train lại với nhãn neutral. Cột `predicted_sentiment` là `TEXT` nên không phải đổi schema.

### 5.4. Đặt model ở đâu? Trong Q3, không đặt trong Q2

```python
@pandas_udf("label string, score float")
def predict(content: pd.Series) -> pd.DataFrame:
    model = get_model()                 # nạp 1 lần mỗi Python worker (biến global), không nạp mỗi batch
    ...                                 # review ngắn hơn 10 ký tự trả về NULL
```

| Lựa chọn | Lợi | Hại |
|---|---|---|
| **Trong Q3, đọc từ silver** (chọn) | Model lỗi (thiếu file, sai phiên bản sklearn) thì **bronze và silver vẫn ghi đều**. Chỉ chấm review đã được dedupe | Thêm một chặng, trễ thêm khoảng một trigger |
| Trong Q2 | Một bước duy nhất, trễ ít hơn | Model lỗi thì dừng luôn việc ghi data lake. Nhãn model lẫn vào silver |
| Service riêng (Flask/FastAPI) | Tách hẳn khỏi Spark | Mỗi review một request HTTP, thêm service phải vận hành. Benchmark cho thấy không cần |

**`pandas_udf` thay vì UDF thường:** dữ liệu chuyển sang Python theo lô bằng Arrow, model chấm cả lô một lần (TF-IDF + LR chạy dạng ma trận). UDF thường gọi Python cho từng dòng nên chậm hơn nhiều.

**Phiên bản thư viện phải khớp:** `lr.joblib` được pickle bằng scikit-learn 1.5.2 (`infra/spark/requirements-ml.txt`). Train ở đâu cũng phải dùng đúng phiên bản này, tốt nhất là train ngay trong container Spark.

### 5.5. Bảng `sentiment/reviews` trong Delta

```
sentiment/reviews:  review_id | product_id | rating | predicted_sentiment | sentiment_score | is_mismatch | model_name | ingest_ts | predicted_at
```

- Replay lại dữ liệu hoặc mất Postgres thì **không phải chạy lại model**.
- Đổi model thì ghi thêm với `model_name` mới, bản cũ vẫn còn để so sánh.
- Là nguồn cho Q4: Q4 đọc stream từ đây thay vì chạy model lần nữa.
- Ghi bằng `mode("append")` với `txnAppId` + `txnVersion = batch_id`. Spark chạy lại batch thì Delta bỏ qua lần ghi trùng.

### 5.6. Vòng đời model

| Việc | Cách làm |
|---|---|
| Train | `docker compose exec spark-worker python3 -m src.sentiment.train`. Ghi `data/models/lr.joblib` + `lr.json` (tham số, F1, ngày train) |
| Triển khai | Container Spark mount `./data/models` vào `/data/models`. Đổi model thì khởi động lại `main.py` (mỗi Python worker nạp model một lần) |
| Theo dõi | Tỉ lệ `is_mismatch` và độ lệch `pos_ratio` (model) so với `rating_pos_ratio` (sao) trên Grafana. Lệch tăng dần nghĩa là cách viết review đã đổi, cần train lại |
| Đánh giá thật | Gán nhãn tay khoảng 300 review "khó" (1–3 sao và một ít 5 sao), lưu ở `data/eval/`, báo cáo macro-F1 trên tập này |

---

## 6. Tổng hợp theo cửa sổ và hiển thị realtime

### 6.1. Q4: tỉ lệ tích cực theo cửa sổ thời gian

```python
agg = (spark.readStream.format("delta").load(SENTIMENT_REVIEWS)
       .withWatermark("ingest_ts", "30 seconds")
       .groupBy(F.window("ingest_ts", "1 minute", "10 seconds"))       # cửa sổ 1 phút, trượt 10 giây
       .agg(F.count("*").alias("n"),
            F.sum((F.col("predicted_sentiment") == "positive").cast("int")).alias("n_pos"),
            F.avg("sentiment_score").alias("avg_score"),
            F.sum((F.col("rating") >= 4).cast("int")).alias("n_rating_pos"),
            F.sum(F.col("is_mismatch").cast("int")).alias("n_mismatch"),
            F.max("ingest_ts").alias("last_ingest_ts")))

agg.writeStream.outputMode("update").foreachBatch(upsert_live_sentiment)
```

**Chạy model trên từng review trước, rồi mới tổng hợp.** Không ghép nhiều review rồi đưa vào model một lần: một câu chê lẫn giữa nhiều câu khen sẽ bị lấn át, và kết quả khó giải thích. Trung bình dự đoán của từng review vừa chính xác hơn vừa dễ hiểu hơn.

| Quyết định | Chọn | Vì sao |
|---|---|---|
| Cột thời gian | `ingest_ts` (timestamp Kafka) | `created_at` có review từ 2013, đặt watermark theo cột đó thì gần như mọi review bị loại vì "đến muộn". `crawled_at` của dữ liệu replay cũng đã cũ |
| Độ dài cửa sổ | 1 phút | Ở tốc độ replay 300 message/giây, khoảng một phần ba có nội dung, nên mỗi cửa sổ có vài nghìn review. Khoảng 100 review đã cho sai số tỉ lệ khoảng ±8 điểm %, khoảng 30 review thì khoảng ±14 điểm % |
| Bước trượt | 10 giây | Đồ thị vừa mượt (mỗi điểm tính trên 1 phút) vừa có điểm mới mỗi 10 giây. Không nên trượt ngắn hơn khoảng thời gian một micro-batch |
| Watermark | 30 giây | Spark giữ state của các cửa sổ chưa đóng. Watermark ngắn thì tốn ít RAM. Dữ liệu ở đây đến theo thứ tự nên hiếm khi trễ |
| Output mode | `update` | Mỗi batch đẩy giá trị tạm của các cửa sổ đang mở, nên đồ thị cập nhật ngay, không phải chờ cửa sổ đóng như `append` |
| Ghi Postgres | Upsert theo `window_start` | Cửa sổ được ghi đè dần cho đến khi đóng |

Các tham số này đặt trong `config.py` (`WINDOW`, `WINDOW_SLIDE`, `WATERMARK`). **Đổi độ dài cửa sổ phải xóa checkpoint của Q4.**

**Luôn hiện `n` cạnh tỉ lệ.** Cửa sổ ở đầu và cuối luồng, hoặc khi luồng thưa, chỉ có vài review. Đánh dấu cửa sổ có `n < 30` là không đáng tin (view `v_sentiment_live` trong `TODO_CODE.md`).

**Không tổng hợp theo từng sản phẩm ở Q4.** Mỗi sản phẩm có rất ít review, cửa sổ theo sản phẩm phải tính theo giờ hoặc ngày. Phần này làm ở gold.

### 6.2. Phân tích ở đâu? Chia theo độ nặng

| Loại | Công cụ | Ví dụ |
|---|---|---|
| **Realtime theo cửa sổ** | Q4 → `live_sentiment` | Tỉ lệ tích cực mỗi phút, số review mỗi phút, độ trễ |
| Gần realtime, theo dòng | SQL view trên `tiki_reviews` | Review mới bị chê, danh sách `is_mismatch` mới nhất |
| Nặng, lịch sử dài | Spark batch → gold | Xu hướng theo tháng, so sánh brand, mốc tỉ lệ tiêu cực bình thường của từng sản phẩm |

**Gold tối thiểu** (`src/batch/gold.py`, chạy mỗi 15–60 phút):

| Bảng | Nội dung |
|---|---|
| `gold/product_daily` | `product_id, d, n_reviews, avg_rating, neg_ratio_rating, n_scored, neg_ratio_model, n_mismatch` |
| `gold/brand_monthly` | Join review với sản phẩm, group theo `brand, month`: số review, rating trung bình, tỉ lệ tiêu cực, tỉ lệ `is_mismatch` |

Gold là chỗ có **shuffle thật** (join + groupBy trên toàn bộ lịch sử), nên dùng để benchmark theo số worker. Tính và lưu ở Delta (`overwrite`, có time travel), rồi chép sang Postgres (`gold_product_daily`, `gold_brand_monthly`) để Grafana đọc.

### 6.3. Các chỉ số nên có

**Realtime (Q4)**
- Tỉ lệ tích cực theo model và theo số sao trên cùng một đồ thị. Độ chênh giữa hai đường cho biết model "nghĩ khác" số sao bao nhiêu.
- Số review mỗi cửa sổ, số `is_mismatch` mỗi cửa sổ.

**Theo sản phẩm / brand (gold, view)**
- Số review, rating trung bình, tỉ lệ tiêu cực (theo sao và theo model) theo ngày/tháng.
- Sản phẩm có tỉ lệ tiêu cực 24 giờ qua cao hơn hẳn mốc lịch sử.

**Chất lượng dữ liệu và model**
- Tỉ lệ review có nội dung. Số bản ghi quarantine mỗi ngày.
- Danh sách review `is_mismatch` mới nhất, ví dụ 5 sao nhưng nội dung chê.

**Sức khỏe pipeline**
- Độ trễ `updated_at - last_ingest_ts` của cửa sổ mới nhất: một review mất bao lâu từ lúc vào Kafka tới lúc lên dashboard.
- `now() - max(updated_at)`: dashboard có còn được cập nhật không.

### 6.4. Độ trễ dự kiến

| Đường đi | Đo được |
|---|---|
| Kafka → model → cửa sổ → Postgres trong **một** query (benchmark, LR, 100 review/s) | p50 2,2 s, p95 4,2 s, p99 5,1 s |
| Kafka → Q2 silver → Q3 sentiment → Q4 cửa sổ → Postgres (pipeline thật, 3 chặng, trigger 10 s) | **Chưa đo.** Mỗi chặng cộng khoảng một trigger cộng thời gian commit Delta, ước lượng thô vài chục giây |

Sau khi viết xong pipeline cần đo lại bằng cột `last_ingest_ts`/`updated_at`. Nếu cần trễ thấp hơn:
- Giảm trigger của Q3 và Q4 xuống vài giây (đổi lại nhiều file nhỏ hơn).
- Hoặc cho một query riêng đọc thẳng Kafka → model → cửa sổ như bản benchmark (`src/bench/stream_job.py`), chấp nhận cửa sổ tính cả bản trùng chưa qua MERGE.

### 6.5. Dashboard: Grafana

| | **Grafana** (chọn) | Metabase | Superset |
|---|---|---|---|
| Đồ thị theo thời gian, tự refresh | ✅ Rất tốt, refresh từ 1 giây | Có, tối thiểu 1 phút | Có |
| Cài đặt | 1 container, datasource và dashboard cấu hình bằng file | 1 container | Nặng |
| Biểu đồ nghiệp vụ (bảng, lọc theo brand) | Đủ dùng | ✅ Tốt hơn | ✅ |
| Đã chạy được trong repo | ✅ (dùng cho benchmark) | ❌ | ❌ |

Chọn Grafana vì yêu cầu chính là **thấy kết quả model thay đổi theo thời gian thực**. Datasource Postgres và dashboard được nạp tự động từ `infra/grafana/provisioning/` và `infra/grafana/dashboards/`.

Các panel đề xuất (SQL cụ thể ở `TODO_CODE.md`):

| Panel | Dữ liệu |
|---|---|
| Tỉ lệ tích cực: model và số sao (time series) | `live_sentiment`, 30 phút gần nhất |
| Số review mỗi cửa sổ (cột) | `live_sentiment.n` |
| Độ trễ tới dashboard (stat + time series) | `updated_at - last_ingest_ts` |
| Review lệch số sao mới nhất (bảng) | `tiki_reviews WHERE is_mismatch` |
| Top sản phẩm bị chê 24 giờ qua (bảng) | View trên `tiki_reviews` |
| Xu hướng theo tháng, so sánh brand | `gold_brand_monthly` |

---

## 7. Vận hành, lỗi và phục hồi

| Sự cố | Điều gì xảy ra | Phục hồi |
|---|---|---|
| Kafka chết | Producer gửi lỗi | Producer retry. ⚠️ Message chưa ghi xuống đĩa có thể mất (RF=1) |
| Spark chết | Kafka giữ message | Chạy lại `main.py`, mỗi query đọc tiếp từ checkpoint |
| Postgres chết | Q3 và Q4 lỗi, Q1 và Q2 vẫn chạy (nếu bắt lỗi từng query, xem `TODO_CODE.md`) | Bật lại Postgres, khởi động lại. Q3 và Q4 đọc tiếp từ checkpoint |
| Thiếu file model hoặc sai phiên bản sklearn | Q3 lỗi ngay batch đầu, Q4 không có dữ liệu mới | Train lại trong container Spark (mục 5.6) |
| Đổi model | Nhãn cũ vẫn còn trong `sentiment/reviews` với `model_name` cũ | Khởi động lại Q3. Muốn chấm lại dữ liệu cũ thì chạy batch đọc silver |
| Đổi độ dài cửa sổ | Checkpoint Q4 không tương thích | Xóa `_checkpoints/window_sentiment`, xóa hoặc giữ bảng `live_sentiment` tùy nhu cầu |
| Sửa logic làm sạch | Silver cũ sai | Xóa silver và checkpoint Q2, **replay từ bronze** bằng batch job |
| JSON sai schema | Vào quarantine | Sửa producer hoặc schema, xử lý lại phần quarantine |
| Thiếu RAM (swap đầy) | Executor treo, Kafka báo timeout | Không bật `kafka-ui` khi chạy. Không chạy model DL. Đóng bớt ứng dụng trên Windows |

**Giám sát tối thiểu**
- `query.lastProgress`: `numInputRows`, `inputRowsPerSecond`, `processedRowsPerSecond`. Nếu processed thấp hơn input trong thời gian dài thì pipeline đang bị dồn.
- Spark tự giữ offset trong checkpoint, không commit về Kafka, nên `kafka-consumer-groups.sh` không thấy lag. Phải so `endOffset` trong `lastProgress` với offset mới nhất của topic.
- Spark UI ở `localhost:4040`, Spark master ở `localhost:8088`, Grafana ở `localhost:3000`.

---

## 8. Lộ trình triển khai

Mỗi bước đều chạy được và demo được trước khi sang bước tiếp theo.

| # | Việc | Trạng thái | Kết quả kiểm chứng |
|---|---|---|---|
| 1 | Hạ tầng Docker: Kafka, Spark + Delta, Postgres, Grafana | ✅ | `smoke_test.py` chạy OK |
| 2 | Backfill + `prepare.py` → kho replay | ✅ | Có `data/source/replay/` |
| 3 | `replay_producer.py` | ⬜ (đang viết dở) | Kafka UI thấy message JSON đúng hợp đồng |
| 4 | Q1 Bronze | ⬜ | Có bảng Delta `bronze/reviews`. Tắt rồi bật Spark không bị trùng |
| 5 | Q2 Silver + quarantine + unit test `transforms.py` | ⬜ | Replay 2 lần cùng một vòng, số dòng silver **không đổi** |
| 6 | Benchmark model sentiment trong streaming, chọn model | ✅ | `data/bench/RESULTS.md` |
| 7 | Q3 Sentiment: model LR + upsert Postgres | ⬜ | `tiki_reviews` có `predicted_sentiment` cho review có nội dung |
| 8 | Q4 Window + dashboard Grafana | ⬜ | Đồ thị tỉ lệ tích cực cập nhật mỗi 10 giây |
| 9 | Gold + `maintenance.py` | ⬜ | Bảng gold trong Delta và Postgres, số file giảm sau OPTIMIZE |
| 10 | Đo độ trễ end-to-end và throughput theo số worker | ⬜ | Bảng kết quả cho báo cáo |

Chi tiết code từng file: [`TODO_CODE.md`](TODO_CODE.md).

---

## 9. Bảng tổng hợp trade-off

| Quyết định | Chọn | Được | Mất / Chấp nhận |
|---|---|---|---|
| Kiến trúc | Kappa | Một bộ logic, một model | Tính lại lịch sử phải replay |
| Nguồn | Backfill + replay | Chủ động tốc độ, không bị WAF chặn | Thời điểm đến là giả lập |
| Message | JSON + `schema_version` | Dễ debug, không thêm hạ tầng | Không kiểm soát schema chặt như Avro |
| Kafka key | `product_id` | Giữ thứ tự theo sản phẩm | Lệch tải partition |
| Replication | RF=1 | Chạy được trên 1 máy | Mất dữ liệu nếu broker hỏng (chỉ hợp với demo) |
| Giao nhận | At-least-once + MERGE + upsert | Đơn giản, không mất, không trùng | Phải dedupe ở downstream |
| Xử lý | Spark SS micro-batch | Batch và stream cùng API, có checkpoint, có `pandas_udf` | Trễ tối thiểu khoảng 2 giây mỗi chặng |
| Trigger | 10 giây | Dashboard gần realtime | Nhiều file nhỏ, cần OPTIMIZE |
| Tách query | Q1–Q4 riêng | Model hoặc Postgres lỗi không chặn ingest | Nhiều chặng hơn, cần nhiều core hơn |
| Model | TF-IDF + LR (ML cổ điển) | Khoảng 4.000 review/s/core, F1 ngang PhoBERT, nhẹ RAM | Không hiểu ngữ cảnh sâu. Nhãn train suy từ sao nên bị nhiễu |
| Vị trí model | Q3, đọc silver | Không chặn ghi data lake, chỉ chấm dữ liệu đã dedupe | Thêm một chặng trễ |
| Lưu kết quả model | Delta `sentiment/reviews` + Postgres | Không phải chấm lại khi replay, so sánh được nhiều model | Lưu thêm một bảng |
| Cửa sổ | 1 phút, trượt 10 giây, theo `ingest_ts` | Đồ thị mượt, cập nhật nhanh, không loại dữ liệu cũ | Không phải thời gian viết review |
| Review không có nội dung | Giữ lại, cờ `has_content` | Thống kê rating đúng | Bước sentiment phải tự lọc |
| Lưu trữ | Delta medallion + Postgres | Replay, MERGE, phân tích nặng, truy vấn nhanh | Lưu dữ liệu nhiều lần |
| Upsert | `psycopg2` + `ON CONFLICT` | Idempotent, ghi song song | Tự viết hàm ghi |
| Dashboard | Grafana | Realtime, cấu hình bằng file | Ít tiện cho phân tích nghiệp vụ kéo thả |
