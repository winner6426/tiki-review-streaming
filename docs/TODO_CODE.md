# Việc còn phải code để hoàn thiện pipeline

File này liệt kê **từng file chưa có hoặc chưa xong**, kèm code để tự gõ lại vào project. Thiết kế và lý do của từng quyết định nằm ở [`PIPELINE.md`](PIPELINE.md). File này chỉ ghi phần "làm thế nào".

Mục tiêu cuối: replay review vào Kafka → Spark làm sạch, ghi Delta → **model LR chấm sentiment ngay trong luồng** → tổng hợp theo cửa sổ 1 phút → Grafana hiện tỉ lệ tích cực theo thời gian thực.

> Code dưới đây viết theo đúng những gì đã chạy được ở phần benchmark (`src/bench/`), nhưng **chưa chạy thử như một pipeline hoàn chỉnh**. Gõ xong bước nào thì chạy kiểm chứng bước đó (cột "Kiểm chứng") rồi mới sang bước sau.

---

## 0. Thứ tự làm

| # | File | Loại | Kiểm chứng |
|---|---|---|---|
| 1 | `src/common/config.py` | Sửa | `python -c "from src.common import config"` |
| 2 | `src/common/spark.py` | Tạo mới | Dùng ở các bước sau |
| 3 | `src/ingestion/replay_producer.py` | Viết tiếp | Kafka UI thấy message, đúng tốc độ `--rate` |
| 4 | `infra/postgres/init.sql` | Sửa | `\dt` trong psql thấy `live_sentiment`, `gold_*` |
| 5 | `docker-compose.yml`, `infra/spark/spark-defaults.conf` | Sửa | `docker compose config` không lỗi |
| 6 | `src/streaming/transforms.py` + `tests/unit/test_transforms.py` | Tạo mới | pytest xanh |
| 7 | `src/streaming/bronze.py` | Tạo mới | Có bảng `bronze/reviews` |
| 8 | `src/streaming/silver.py` | Tạo mới | Replay 2 lần cùng một vòng, số dòng silver không đổi |
| 9 | `src/sentiment/textnorm.py`, `teencode.csv` + test | Chép từ `src/bench/` | pytest xanh |
| 10 | `src/sentiment/train.py` | Tạo mới | Có `data/models/lr.joblib`, test macro-F1 khoảng 0,85 |
| 11 | `src/sentiment/model.py` | Tạo mới | Gọi `predict` trong container ra nhãn đúng |
| 12 | `src/streaming/pg.py` | Tạo mới | Dùng ở bước 13–14 |
| 13 | `src/streaming/sentiment.py` (Q3) | Tạo mới | `tiki_reviews` có `predicted_sentiment` |
| 14 | `src/streaming/windows.py` (Q4) | Tạo mới | `live_sentiment` có dòng mới mỗi 10 giây |
| 15 | `src/streaming/main.py` | Tạo mới | Chạy cả 6 query cùng lúc |
| 16 | `infra/postgres/views.sql` | Tạo mới | `SELECT * FROM v_sentiment_live` |
| 17 | Dashboard Grafana `pipeline.json` | Tạo mới | Đồ thị cập nhật mỗi 5–10 giây |
| 18 | `src/batch/gold.py` | Tạo mới | Bảng `gold_*` trong Postgres có dữ liệu |
| 19 | `src/batch/maintenance.py` | Tạo mới | Số file trong `silver/reviews` giảm |
| 20 | Đo độ trễ end-to-end | Chạy SQL | Có số p50/p95/p99 cho báo cáo |
| 21 | Dọn dẹp + `README.md` | Sửa | |

Lưu ý chung:
- Code trong `src/streaming/`, `src/sentiment/`, `src/batch/` chạy **trong container Spark**: `docker compose exec spark-master /opt/spark/bin/spark-submit <file>`.
- Code trong `src/ingestion/` chạy **trên máy**: `python -m src.ingestion.<tên>` từ thư mục gốc repo.
- Trên Git Bash, đặt `export MSYS_NO_PATHCONV=1` trước các lệnh `docker compose exec`, nếu không đường dẫn `/opt/...` bị đổi thành đường dẫn Windows.
- Postgres đã có bảng `sentiment_window` và `stream_batches` của phần benchmark. Bảng cửa sổ của pipeline thật đặt tên **`live_sentiment`** để không đụng nhau.

---

## 1. `src/common/config.py` — sửa

**Xóa** dòng `SCHEMA_VERSION = 1.0` ở đầu file. `schema.py` đã có `SCHEMA_VERSION = 1` (kiểu int, đúng với `schema_version INT` trong hợp đồng). Để hai chỗ thì dễ lệch nhau.

**Đổi** dòng `TRIGGER`:

```python
TRIGGER = os.getenv("TRIGGER", "10 seconds")      # 10 giây để dashboard gần realtime (PIPELINE.md 3.6)
```

**Thêm** vào cuối file:

```python
# Kafka nhìn từ trong mạng Docker (Spark dùng). KAFKA_BOOTSTRAP ở trên dành cho producer chạy trên máy.
KAFKA_BOOTSTRAP_SPARK = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:19092")

# Delta: bảng kết quả model + gold
SENTIMENT_REVIEWS = f"{LAKE}/sentiment/reviews"
GOLD_PRODUCT_DAILY = f"{GOLD}/product_daily"
GOLD_BRAND_MONTHLY = f"{GOLD}/brand_monthly"

# Q3, Q4 đọc stream từ bảng Delta: tối đa bao nhiêu file mỗi micro-batch
MAX_FILES_PER_TRIGGER = int(os.getenv("MAX_FILES_PER_TRIGGER", "100"))

# Cửa sổ realtime (Q4). Đổi WINDOW / WINDOW_SLIDE thì phải xóa checkpoint window_sentiment.
WINDOW = os.getenv("WINDOW", "1 minute")
WINDOW_SLIDE = os.getenv("WINDOW_SLIDE", "10 seconds")
WATERMARK = os.getenv("WATERMARK", "30 seconds")

# Model sentiment
MODEL_DIR = os.getenv("MODEL_DIR", "/data/models")
SENTIMENT_MODEL = os.getenv("SENTIMENT_MODEL", f"{MODEL_DIR}/lr.joblib")
MODEL_NAME = os.getenv("MODEL_NAME", "tfidf-lr-v1")
MIN_CONTENT_LEN = 10              # review ngắn hơn thì không chấm (giống lúc train)
MISMATCH_LOW = 0.2                # 4–5 sao mà P(tích cực) <= 0,2  -> lệch
MISMATCH_HIGH = 0.8               # 1–2 sao mà P(tích cực) >= 0,8  -> lệch
```

Dòng `GOLD = f"{LAKE}/gold"   # chưa nghĩ ra` sửa lại comment thành `# bảng tổng hợp (src/batch/gold.py)`.

---

## 2. `src/common/spark.py` — tạo mới

```python
"""Tạo SparkSession và đọc Kafka, dùng chung cho các query streaming và job batch."""
from pyspark.sql import DataFrame, SparkSession

from src.common import config


def get_spark(app: str) -> SparkSession:
    # Delta extension, địa chỉ master đã đặt trong infra/spark/spark-defaults.conf
    spark = (SparkSession.builder.appName(app)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka(spark: SparkSession, topic: str) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SPARK)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")          # chỉ có tác dụng lần đầu, sau đó đọc từ checkpoint
            .option("maxOffsetsPerTrigger", config.MAX_OFFSETS_PER_TRIGGER)
            .option("failOnDataLoss", "false")
            .load())
```

---

## 3. `src/ingestion/replay_producer.py` — viết tiếp

File hiện dừng ở dòng `def to_message(...)`. Giữ nguyên phần import và `iter_rows`, thêm `from kafka import KafkaProducer`, rồi viết tiếp:

```python
from kafka import KafkaProducer

ROUND_OFFSET = 10**10       # vòng r: review_id + r * 10^10, để vòng sau không bị MERGE coi là trùng


def to_message(row: dict, what: str, round_: int, source: str) -> dict:
    msg = dict(row)
    msg["crawled_at"] = int(time.time())          # thời điểm message được phát
    msg["source"] = source
    msg["schema_version"] = SCHEMA_VERSION
    if what == "reviews":
        msg["review_id"] = row["review_id"] + round_ * ROUND_OFFSET
        msg["replay_round"] = round_
    return msg


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        key_serializer=lambda k: str(k).encode(),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all", retries=5, linger_ms=20, compression_type="gzip",
    )


def main():
    ap = argparse.ArgumentParser(description="Phát kho replay vào Kafka với tốc độ cố định")
    ap.add_argument("--what", choices=["reviews", "products"], default="reviews")
    ap.add_argument("--rate", type=float, default=300, help="message mỗi giây")
    ap.add_argument("--rounds", type=int, default=1, help="số vòng phát lại, 0 = lặp mãi")
    ap.add_argument("--start-round", type=int, default=0)
    ap.add_argument("--limit", type=int, help="mỗi vòng chỉ gửi N message (để test)")
    ap.add_argument("--source", default="replay")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")

    if args.what == "reviews":
        path, topic = os.path.join(config.SOURCE_REPLAY, "reviews"), config.TOPIC_REVIEWS
    else:
        path, topic = os.path.join(config.SOURCE_REPLAY, "products.parquet"), config.TOPIC_PRODUCTS

    rounds = (itertools.count(args.start_round) if args.rounds == 0
              else range(args.start_round, args.start_round + args.rounds))
    producer = make_producer()
    sent, t0 = 0, time.perf_counter()
    try:
        for r in rounds:
            rows = iter_rows(path)
            if args.limit:
                rows = itertools.islice(rows, args.limit)
            for row in rows:
                producer.send(topic, key=row["product_id"], value=to_message(row, args.what, r, args.source))
                sent += 1
                # giữ tốc độ trung bình đúng --rate. Ngủ theo cụm (>= 5 ms) vì time.sleep trên Windows
                # không chính xác với khoảng ngắn, ngủ từng message sẽ làm tốc độ thật thấp hơn.
                ahead = t0 + sent / args.rate - time.perf_counter()
                if ahead > 0.005:
                    time.sleep(ahead)
                if sent % 10_000 == 0:
                    log.info("vòng %d: đã gửi %d, %.0f msg/s", r, sent, sent / (time.perf_counter() - t0))
            log.info("Xong vòng %d", r)
    except KeyboardInterrupt:
        log.info("Dừng theo yêu cầu")
    finally:
        producer.flush()
        producer.close()
        log.info("Tổng cộng %d message trong %.0f giây", sent, time.perf_counter() - t0)


if __name__ == "__main__":
    main()
```

Chạy (trên máy, Kafka đã bật):

```bash
python -m src.ingestion.replay_producer --what products --rate 2000           # gửi sản phẩm trước, 1 lần
python -m src.ingestion.replay_producer --rate 300 --rounds 0                  # review, lặp mãi tới khi Ctrl+C
python -m src.ingestion.replay_producer --rate 50 --limit 2000                 # thử nhanh
```

Mở `http://localhost:8080` (Kafka UI, bật bằng `docker compose up -d kafka-ui`) để xem message.

**Phụ:** hàm `load_csv` trong `prepare.py` đang là `pass`. Nếu không dùng CSV cũ làm nguồn nữa thì xóa luôn hàm này.

---

## 4. `infra/postgres/init.sql` — sửa

File này chỉ tự chạy **lần đầu** tạo volume `pg-data`. Viết sao cho chạy lại nhiều lần không lỗi (`IF NOT EXISTS`), rồi áp vào Postgres đang chạy bằng:

```bash
docker compose exec -T postgres psql -U tiki -d tiki < infra/postgres/init.sql
```

Nội dung đầy đủ:

```sql
-- Bảng review (Q3 upsert). Xem docs/PIPELINE.md mục 4.5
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
    predicted_sentiment TEXT,
    sentiment_score     REAL,
    is_mismatch         BOOLEAN,
    model_name          TEXT,
    crawled_at          TIMESTAMP,
    ingest_ts           TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT now()
);
-- bảng đã tạo từ bản init.sql cũ thì thêm 2 cột mới
ALTER TABLE tiki_reviews ADD COLUMN IF NOT EXISTS model_name TEXT;
ALTER TABLE tiki_reviews ADD COLUMN IF NOT EXISTS ingest_ts  TIMESTAMP;

CREATE INDEX IF NOT EXISTS idx_tr_product_created ON tiki_reviews (product_id, created_at);
CREATE INDEX IF NOT EXISTS idx_tr_ingest          ON tiki_reviews (ingest_ts);
CREATE INDEX IF NOT EXISTS idx_tr_mismatch        ON tiki_reviews (ingest_ts) WHERE is_mismatch;

CREATE TABLE IF NOT EXISTS tiki_products (
    product_id    BIGINT,
    name          TEXT,
    brand_name    TEXT,
    price         BIGINT,
    list_price    BIGINT,
    discount_rate INT,
    crawled_at    TIMESTAMP,
    PRIMARY KEY (product_id, crawled_at)
);

-- Cửa sổ realtime (Q4). Khác bảng sentiment_window của benchmark.
CREATE TABLE IF NOT EXISTS live_sentiment (
    window_start   TIMESTAMP PRIMARY KEY,
    window_end     TIMESTAMP NOT NULL,
    n              INT,
    n_pos          INT,
    avg_score      REAL,
    n_rating_pos   INT,
    n_mismatch     INT,
    last_ingest_ts TIMESTAMP,
    updated_at     TIMESTAMP DEFAULT now()
);

-- Gold (src/batch/gold.py ghi lại toàn bộ mỗi lần chạy)
CREATE TABLE IF NOT EXISTS gold_product_daily (
    product_id       BIGINT,
    d                DATE,
    n_reviews        INT,
    avg_rating       REAL,
    neg_ratio_rating REAL,
    n_scored         INT,
    neg_ratio_model  REAL,
    n_mismatch       INT,
    PRIMARY KEY (product_id, d)
);

CREATE TABLE IF NOT EXISTS gold_brand_monthly (
    brand_name       TEXT,
    month            TEXT,
    n_reviews        INT,
    avg_rating       REAL,
    neg_ratio_rating REAL,
    neg_ratio_model  REAL,
    mismatch_ratio   REAL,
    PRIMARY KEY (brand_name, month)
);
```

---

## 5. `docker-compose.yml` và `infra/spark/spark-defaults.conf` — sửa

`docker-compose.yml`, trong khối `x-spark` → `volumes`, thêm:

```yaml
    - ./data/models:/data/models          # model sentiment dùng trong pipeline (train.py ghi, Q3 đọc)
```

Trong service `spark-worker`, nâng core để 6 query chạy song song (nếu RAM Docker cho phép):

```yaml
    environment:
      SPARK_WORKER_CORES: 4
      SPARK_WORKER_MEMORY: 2g
```

`infra/spark/spark-defaults.conf`, thêm:

```
# nhiều query streaming trong 1 ứng dụng: chia tài nguyên công bằng thay vì xếp hàng
spark.scheduler.mode              FAIR
spark.sql.session.timeZone        UTC
```

Sửa `spark-defaults.conf` thì phải build lại image: `docker compose build spark-master` rồi `docker compose up -d spark-master spark-worker`.

---

## 6. `src/streaming/transforms.py` — tạo mới

Hàm thuần, không đọc/ghi gì, nên test được.

```python
"""Parse + làm sạch review/sản phẩm. Chỉ biến đổi DataFrame, không đọc/ghi."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common import config

# schema của DataFrame đọc từ Kafka (dùng để tạo bảng rỗng và viết test)
KAFKA_SCHEMA = ("key binary, value binary, topic string, partition int, offset long, "
                "timestamp timestamp, timestampType int")


def parse(raw: DataFrame, ddl: str) -> DataFrame:
    """Kafka -> json gốc + struct r theo hợp đồng + thời điểm vào Kafka."""
    return (raw.select(F.col("value").cast("string").alias("json"),
                       F.col("timestamp").alias("ingest_ts"),
                       "partition", "offset")
            .withColumn("r", F.from_json("json", ddl)))


def flag_valid_reviews(parsed: DataFrame) -> DataFrame:
    """Thêm cột valid. Dòng valid = false đi vào quarantine."""
    ok = (F.col("r.review_id").isNotNull() & F.col("r.product_id").isNotNull()
          & F.col("r.created_at").isNotNull() & F.col("r.rating").between(1, 5))
    return parsed.withColumn("valid", F.coalesce(ok, F.lit(False)))


def clean_text(c):
    c = F.regexp_replace(F.coalesce(c, F.lit("")), "<[^>]+>", " ")     # bỏ thẻ HTML
    return F.trim(F.regexp_replace(c, r"\s+", " "))                     # gộp khoảng trắng
    # KHÔNG bỏ emoji: model LR dùng emoji làm đặc trưng


def clean_reviews(valid: DataFrame) -> DataFrame:
    """Đầu vào: các dòng valid của flag_valid_reviews. Đầu ra: schema của silver/reviews."""
    rating = F.col("rating")
    return (valid.select("r.*", "ingest_ts", "partition", "offset")
            .withColumn("title", clean_text(F.col("title")))
            .withColumn("content", clean_text(F.col("content")))
            .withColumn("content_len", F.length("content"))
            .withColumn("has_content", F.col("content_len") >= config.MIN_CONTENT_LEN)
            .withColumn("created_at", F.timestamp_seconds("created_at"))
            .withColumn("purchased_at", F.timestamp_seconds("purchased_at"))
            .withColumn("crawled_at", F.timestamp_seconds("crawled_at"))
            .withColumn("review_month", F.date_format("created_at", "yyyy-MM"))
            .withColumn("sentiment_by_rating",
                        F.when(rating >= 4, "positive").when(rating == 3, "neutral").otherwise("negative")))


def clean_products(parsed: DataFrame) -> DataFrame:
    return (parsed.filter(F.col("r.product_id").isNotNull())
            .select("r.*", "ingest_ts")
            .withColumn("crawled_at", F.timestamp_seconds("crawled_at")))
```

### `tests/unit/test_transforms.py`

Image Spark chưa có pytest. Thêm `pytest==8.3.3` vào `infra/spark/requirements-ml.txt` rồi build lại, hoặc cài tạm: `docker compose exec spark-master pip install pytest`. Chạy:

```bash
docker compose exec spark-master python3 -m pytest tests -q
```

```python
import datetime

import pytest
from pyspark.sql import SparkSession

from src.common.schema import REVIEW_DDL
from src.streaming import transforms as T


@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder.master("local[1]").appName("test")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


def kafka_df(spark, *jsons):
    ts = datetime.datetime(2026, 11, 15)
    rows = [(None, j.encode(), "t", 0, i, ts, 0) for i, j in enumerate(jsons)]
    return spark.createDataFrame(rows, T.KAFKA_SCHEMA)


def test_valid_flag(spark):
    df = T.flag_valid_reviews(T.parse(kafka_df(
        spark,
        '{"review_id":1,"product_id":2,"rating":5,"created_at":1700000000}',
        'không phải json',
        '{"review_id":3,"product_id":2,"rating":9,"created_at":1700000000}',   # rating sai
        '{"product_id":2,"rating":4,"created_at":1700000000}',                 # thiếu review_id
    ), REVIEW_DDL))
    assert [r.valid for r in df.orderBy("offset").collect()] == [True, False, False, False]


def test_clean(spark):
    df = T.clean_reviews(T.flag_valid_reviews(T.parse(kafka_df(
        spark,
        '{"review_id":1,"product_id":2,"rating":2,"content":"<b>Hàng  tệ quá</b> 😡","created_at":1700000000}',
    ), REVIEW_DDL)))
    r = df.first()
    assert r.content == "Hàng tệ quá 😡"
    assert r.has_content is True
    assert r.sentiment_by_rating == "negative"
    assert r.review_month == "2023-11"
```

---

## 7. `src/streaming/bronze.py` — tạo mới (Q1)

```python
"""Q1: Kafka -> Delta bronze, giữ nguyên message gốc."""
from pyspark.sql import functions as F

from src.common import config
from src.common.spark import read_kafka


def start(spark, topic=config.TOPIC_REVIEWS, path=config.BRONZE_REVIEWS, name="bronze_reviews"):
    out = read_kafka(spark, topic).select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("ingest_ts"),
        F.to_date("timestamp").alias("ingest_date"),
    )
    return (out.writeStream.format("delta").queryName(name)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/{name}")
            .partitionBy("ingest_date")
            .trigger(processingTime=config.TRIGGER)
            .start(path))


def start_products(spark):
    return start(spark, config.TOPIC_PRODUCTS, config.BRONZE_PRODUCTS, "bronze_products")
```

Kiểm chứng (pyspark trong container: `docker compose exec spark-master /opt/spark/bin/pyspark`):

```python
spark.read.format("delta").load("/data/lake/bronze/reviews").count()
```

---

## 8. `src/streaming/silver.py` — tạo mới (Q2)

```python
"""Q2: Kafka -> parse -> làm sạch -> MERGE vào silver. Message lỗi -> quarantine.
Sản phẩm: Kafka -> silver/products (giữ lịch sử giá) + Postgres tiki_products."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.common import config
from src.common.schema import PRODUCT_DDL, REVIEW_DDL
from src.common.spark import read_kafka
from src.streaming import pg
from src.streaming import transforms as T


def ensure_tables(spark):
    """Tạo bảng silver rỗng trước khi chạy, để Q3 readStream không lỗi vì bảng chưa tồn tại."""
    if not DeltaTable.isDeltaTable(spark, config.SILVER_REVIEWS):
        empty = T.clean_reviews(T.flag_valid_reviews(
            T.parse(spark.createDataFrame([], T.KAFKA_SCHEMA), REVIEW_DDL)))
        empty.write.format("delta").partitionBy("review_month").save(config.SILVER_REVIEWS)


def merge_reviews(batch_df, batch_id):
    spark = batch_df.sparkSession
    batch_df.persist()

    bad = batch_df.filter(~F.col("valid"))
    if not bad.isEmpty():
        (bad.select("json", "ingest_ts", "partition", "offset")
            .withColumn("batch_id", F.lit(batch_id))
            .write.format("delta").mode("append")
            .option("txnAppId", "quarantine_reviews").option("txnVersion", batch_id)   # chạy lại batch thì bỏ qua
            .save(config.QUARANTINE_REVIEWS))

    # dropDuplicates là bắt buộc: MERGE chỉ có whenNotMatchedInsert sẽ chèn cả 2 bản trùng trong cùng batch
    good = T.clean_reviews(batch_df.filter("valid")).dropDuplicates(["review_id"])
    if not good.isEmpty():
        (DeltaTable.forPath(spark, config.SILVER_REVIEWS).alias("t")
            .merge(good.alias("s"), "t.review_id = s.review_id")
            .whenNotMatchedInsertAll()          # chỉ chèn, không sửa -> Q3 đọc stream bình thường được
            .execute())
    batch_df.unpersist()


def start(spark):
    parsed = T.flag_valid_reviews(T.parse(read_kafka(spark, config.TOPIC_REVIEWS), REVIEW_DDL))
    return (parsed.writeStream.queryName("silver_reviews")
            .foreachBatch(merge_reviews)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/silver_reviews")
            .trigger(processingTime=config.TRIGGER)
            .start())


PRODUCT_PG_COLS = ["product_id", "name", "brand_name", "price", "list_price", "discount_rate", "crawled_at"]


def merge_products(batch_df, batch_id):
    spark = batch_df.sparkSession
    df = T.clean_products(batch_df).dropDuplicates(["product_id", "crawled_at"]).persist()
    if not df.isEmpty():
        if not DeltaTable.isDeltaTable(spark, config.SILVER_PRODUCTS):
            df.limit(0).write.format("delta").save(config.SILVER_PRODUCTS)
        (DeltaTable.forPath(spark, config.SILVER_PRODUCTS).alias("t")
            .merge(df.alias("s"), "t.product_id = s.product_id AND t.crawled_at = s.crawled_at")
            .whenNotMatchedInsertAll().execute())
        pg.upsert(df.select(*PRODUCT_PG_COLS), "tiki_products", key=["product_id", "crawled_at"],
                  touch_updated_at=False)
    df.unpersist()


def start_products(spark):
    parsed = T.parse(read_kafka(spark, config.TOPIC_PRODUCTS), PRODUCT_DDL)
    return (parsed.writeStream.queryName("silver_products")
            .foreachBatch(merge_products)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/silver_products")
            .trigger(processingTime=config.TRIGGER)
            .start())
```

Kiểm chứng dedupe: gửi cùng một vòng 2 lần (`--start-round 0 --rounds 1 --limit 5000` chạy 2 lần), số dòng silver vẫn là 5000:

```python
spark.read.format("delta").load("/data/lake/silver/reviews").count()
```

---

## 9. `src/sentiment/textnorm.py` + `teencode.csv` — chép từ bench

```bash
mkdir -p src/sentiment
touch src/sentiment/__init__.py
cp src/bench/textnorm.py src/bench/teencode.csv src/sentiment/
```

Không sửa gì trong code. Sửa docstring đầu file cho đúng đường dẫn mới (`src/sentiment/teencode.csv`). Giữ dòng ghi nguồn: từ điển teencode lấy từ repo social-media-sentiment-analysis- (Thinh020305).

> ⚠️ File `lr.joblib` của bench được pickle với tham chiếu tới `src.bench.textnorm.clean_emoji_list`. Model của pipeline phải **train lại bằng `src/sentiment/train.py`** (bước 10) để tham chiếu tới `src.sentiment.textnorm`. Nếu sau này xóa `src/bench/` thì model bench không nạp được nữa, còn model pipeline vẫn chạy.

### `tests/unit/test_textnorm.py`

Không cần Spark, chạy trên máy được (`python -m pytest tests/unit/test_textnorm.py`):

```python
from src.sentiment import textnorm


def test_teencode():
    assert textnorm.clean("Sp ok k bị lỗi") == "sản phẩm ok không bị lỗi"


def test_url_phone_removed():
    assert textnorm.clean("xem http://a.vn gọi 0912345678 nhé") == "xem gọi nhé"


def test_emoji_kept_as_token():
    assert textnorm.clean_emoji("tốt 😍") == "tốt 😍"
    assert textnorm.clean("tốt 😍") == "tốt"
```

---

## 10. `src/sentiment/train.py` — tạo mới

Train trong container Spark để đúng phiên bản scikit-learn (1.5.2) với executor. Dữ liệu train/test là các file đã tạo ở phần benchmark (`data/bench/train.parquet`, `test.parquet`). Nếu đã xóa thì tạo lại bằng `python -m src.bench.build_dataset` và `python -m src.bench.build_dataset --train`.

```python
"""Train model sentiment cho pipeline: làm sạch teencode + TF-IDF + Logistic Regression.

    docker compose exec spark-worker python3 -m src.sentiment.train

Tham số lấy từ kết quả dò ở src/bench/train_ml.py (C = 10) và src/bench/try_clean.py (clean_emoji).
Ghi data/models/lr.joblib + lr.json.
"""
import argparse
import datetime
import json
import os
import time

import joblib
import pandas as pd
import sklearn
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer

from src.common import config
from src.sentiment import textnorm


def build(C: float = 10.0):
    return make_pipeline(
        FunctionTransformer(textnorm.clean_emoji_list),          # làm sạch nằm TRONG model -> streaming tự làm giống hệt
        TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=200_000, sublinear_tf=True,
                        token_pattern=textnorm.TOKEN_PATTERN),
        LogisticRegression(C=C, class_weight="balanced", max_iter=3000),
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", default="/data/bench/train.parquet")
    ap.add_argument("--test", default="/data/bench/test.parquet")
    ap.add_argument("--C", type=float, default=10.0)
    ap.add_argument("--out", default=config.SENTIMENT_MODEL)
    args = ap.parse_args()

    train, test = pd.read_parquet(args.train), pd.read_parquet(args.test)
    t = time.time()
    pipe = build(args.C).fit(train["content"].tolist(), train["is_positive"].to_numpy())
    fit_s = time.time() - t
    pred = pipe.predict(test["content"].tolist())

    info = {
        "model_name": config.MODEL_NAME,
        "C": args.C,
        "train_rows": len(train),
        "test_rows": len(test),
        "test_macro_f1": round(f1_score(test["is_positive"], pred, average="macro"), 4),
        "sklearn": sklearn.__version__,
        "fit_s": round(fit_s, 1),
        "trained_at": datetime.datetime.now().isoformat(timespec="seconds"),
    }
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    joblib.dump(pipe, args.out + ".tmp")
    os.replace(args.out + ".tmp", args.out)                     # ghi xong mới thay, worker không đọc phải file dở
    json.dump(info, open(args.out.replace(".joblib", ".json"), "w"), indent=2)
    print(json.dumps(info, indent=2))


if __name__ == "__main__":
    main()
```

Kết quả mong đợi: `test_macro_f1` khoảng 0,85 (bench đo được 0,8518), fit khoảng 20 giây.

---

## 11. `src/sentiment/model.py` — tạo mới

```python
"""Nạp model sentiment và chấm điểm. Được gọi trong pandas_udf của Q3, tức chạy trên executor."""
import numpy as np
import pandas as pd

from src.common import config

_model = None          # mỗi Python worker nạp 1 lần, các batch sau dùng lại


def get_model():
    global _model
    if _model is None:
        import joblib
        _model = joblib.load(config.SENTIMENT_MODEL)
    return _model


def predict(texts: pd.Series) -> pd.DataFrame:
    """texts: cột content của silver. Trả về label ('positive'/'negative') và score = P(tích cực).
    Review ngắn hơn MIN_CONTENT_LEN trả về NULL cả hai cột."""
    texts = texts.fillna("")
    ok = (texts.str.len() >= config.MIN_CONTENT_LEN).to_numpy()
    score = np.full(len(texts), np.nan, dtype="float32")
    if ok.any():
        score[ok] = get_model().predict_proba(texts[ok].tolist())[:, 1]
    label = np.where(score >= 0.5, "positive", "negative").astype(object)
    label[~ok] = None
    return pd.DataFrame({"label": label, "score": score})       # NaN -> NULL khi Spark chuyển về
```

Kiểm chứng trong container:

```bash
docker compose exec spark-worker python3 -c "
import pandas as pd; from src.sentiment import model
print(model.predict(pd.Series(['Sp tốt, giao nhanh 😍', 'hàng lỗi, shop ko trả lời', 'ok'])))"
```

Mong đợi: dòng 1 positive, dòng 2 negative, dòng 3 NULL (quá ngắn).

---

## 12. `src/streaming/pg.py` — tạo mới

```python
"""Upsert DataFrame vào Postgres bằng INSERT ... ON CONFLICT. Mỗi partition tự ghi, chạy song song trên executor."""
from src.common import config


def upsert_sql(table, cols, key, touch_updated_at=True):
    sets = [f"{c} = EXCLUDED.{c}" for c in cols if c not in key]
    if touch_updated_at:
        sets.append("updated_at = now()")
    action = "DO UPDATE SET " + ", ".join(sets) if sets else "DO NOTHING"
    return (f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
            f"ON CONFLICT ({', '.join(key)}) {action}")


def upsert(df, table, key, touch_updated_at=True, page_size=1000):
    sql = upsert_sql(table, df.columns, key, touch_updated_at)
    conn_args = dict(host=config.PG_HOST, port=config.PG_PORT, dbname=config.PG_DB,
                     user=config.PG_USER, password=config.PG_PASSWORD)

    def write_part(rows):
        import psycopg2
        from psycopg2.extras import execute_values
        conn = psycopg2.connect(**conn_args)
        try:
            with conn, conn.cursor() as cur:            # hết khối with -> commit
                buf = []
                for r in rows:
                    buf.append(tuple(r))
                    if len(buf) >= page_size:
                        execute_values(cur, sql, buf, page_size=page_size)
                        buf = []
                if buf:
                    execute_values(cur, sql, buf, page_size=page_size)
        finally:
            conn.close()

    df.foreachPartition(write_part)
```

Lưu ý: trong cùng một lệnh `INSERT ... ON CONFLICT`, hai dòng **trùng khóa** sẽ báo lỗi "cannot affect row a second time". Dữ liệu đưa vào phải không trùng khóa trong một batch. Silver đã dedupe, còn Q4 mỗi batch chỉ có một dòng cho mỗi cửa sổ.

---

## 13. `src/streaming/sentiment.py` — tạo mới (Q3)

```python
"""Q3: silver (readStream) -> model LR (pandas_udf) -> Delta sentiment/reviews + Postgres tiki_reviews."""
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.common import config
from src.streaming import pg

SENTIMENT_DDL = ("review_id BIGINT, product_id BIGINT, rating INT, predicted_sentiment STRING, "
                 "sentiment_score FLOAT, is_mismatch BOOLEAN, model_name STRING, "
                 "ingest_ts TIMESTAMP, predicted_at TIMESTAMP")
DELTA_COLS = [c.split()[0] for c in SENTIMENT_DDL.split(", ")]
PG_COLS = ["review_id", "product_id", "rating", "content", "has_content", "created_at", "purchased_at",
           "customer_hash", "sentiment_by_rating", "predicted_sentiment", "sentiment_score",
           "is_mismatch", "model_name", "crawled_at", "ingest_ts"]


@F.pandas_udf("label string, score float")
def _predict(content: pd.Series) -> pd.DataFrame:
    from src.sentiment import model          # import trên executor
    return model.predict(content)


# asNondeterministic: không cho Spark gộp/nhân bản lời gọi UDF khi lấy p.label và p.score
predict_udf = _predict.asNondeterministic()


def ensure_table(spark):
    if not DeltaTable.isDeltaTable(spark, config.SENTIMENT_REVIEWS):
        spark.createDataFrame([], SENTIMENT_DDL).write.format("delta").save(config.SENTIMENT_REVIEWS)


def score(silver):
    s = F.col("sentiment_score")
    mismatch = (((F.col("rating") >= 4) & (s <= config.MISMATCH_LOW))
                | ((F.col("rating") <= 2) & (s >= config.MISMATCH_HIGH)))
    return (silver.withColumn("p", predict_udf("content"))
            .withColumn("predicted_sentiment", F.col("p.label"))
            .withColumn("sentiment_score", F.col("p.score"))
            .drop("p")
            .withColumn("is_mismatch", F.when(F.col("predicted_sentiment").isNotNull(), mismatch))
            .withColumn("model_name", F.lit(config.MODEL_NAME))
            .withColumn("predicted_at", F.current_timestamp()))


def write_batch(df, batch_id):
    # persist: model chỉ chạy 1 lần, dùng chung cho 2 lần ghi bên dưới
    df.persist()
    scored = df.filter(F.col("predicted_sentiment").isNotNull())
    if not scored.isEmpty():
        (scored.select(*DELTA_COLS).write.format("delta").mode("append")
            .option("txnAppId", "sentiment_reviews").option("txnVersion", batch_id)
            .save(config.SENTIMENT_REVIEWS))
    pg.upsert(df.select(*PG_COLS), "tiki_reviews", key=["review_id"])   # mọi review, kể cả không có nội dung
    df.unpersist()


def start(spark):
    silver = (spark.readStream.format("delta")
              .option("maxFilesPerTrigger", config.MAX_FILES_PER_TRIGGER)
              .load(config.SILVER_REVIEWS))
    return (score(silver).writeStream.queryName("sentiment_reviews")
            .foreachBatch(write_batch)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/sentiment_reviews")
            .trigger(processingTime=config.TRIGGER)
            .start())
```

Kiểm chứng:

```sql
SELECT predicted_sentiment, count(*), avg(sentiment_score) FROM tiki_reviews GROUP BY 1;
SELECT rating, left(content, 80), sentiment_score FROM tiki_reviews WHERE is_mismatch LIMIT 10;
```

---

## 14. `src/streaming/windows.py` — tạo mới (Q4)

```python
"""Q4: sentiment/reviews (readStream) -> cửa sổ trượt theo ingest_ts -> Postgres live_sentiment."""
from pyspark.sql import functions as F

from src.common import config
from src.streaming import pg


def start(spark):
    s = (spark.readStream.format("delta")
         .option("maxFilesPerTrigger", config.MAX_FILES_PER_TRIGGER)
         .load(config.SENTIMENT_REVIEWS)
         .filter(F.col("model_name") == config.MODEL_NAME))       # bảng có thể chứa kết quả của model cũ

    agg = (s.withWatermark("ingest_ts", config.WATERMARK)
           .groupBy(F.window("ingest_ts", config.WINDOW, config.WINDOW_SLIDE))
           .agg(F.count("*").alias("n"),
                F.sum((F.col("predicted_sentiment") == "positive").cast("int")).alias("n_pos"),
                F.avg("sentiment_score").alias("avg_score"),
                F.sum((F.col("rating") >= 4).cast("int")).alias("n_rating_pos"),
                F.sum(F.col("is_mismatch").cast("int")).alias("n_mismatch"),
                F.max("ingest_ts").alias("last_ingest_ts"))
           .select(F.col("window.start").alias("window_start"),
                   F.col("window.end").alias("window_end"),
                   "n", "n_pos", "avg_score", "n_rating_pos", "n_mismatch", "last_ingest_ts"))

    return (agg.writeStream.queryName("window_sentiment")
            .outputMode("update")            # đẩy giá trị tạm của cửa sổ đang mở, đồ thị cập nhật ngay
            .foreachBatch(lambda df, batch_id: pg.upsert(df, "live_sentiment", key=["window_start"]))
            .option("checkpointLocation", f"{config.CHECKPOINTS}/window_sentiment")
            .trigger(processingTime=config.TRIGGER)
            .start())
```

Kiểm chứng:

```sql
SELECT window_start, n, round(n_pos::numeric / n, 3) AS pos_ratio, updated_at - last_ingest_ts AS lag
FROM live_sentiment ORDER BY window_start DESC LIMIT 10;
```

---

## 15. `src/streaming/main.py` — tạo mới

```python
"""Chạy toàn bộ pipeline streaming trong 1 ứng dụng Spark.

    docker compose exec spark-master /opt/spark/bin/spark-submit src/streaming/main.py

Query nào chết (ví dụ Postgres tắt làm Q3/Q4 lỗi) thì chờ 30 giây rồi khởi động lại query đó,
các query khác vẫn chạy.
"""
import logging
import time

from src.common.spark import get_spark
from src.streaming import bronze, sentiment, silver, windows

log = logging.getLogger("pipeline")

STARTERS = {
    "bronze_reviews": bronze.start,
    "bronze_products": bronze.start_products,
    "silver_reviews": silver.start,
    "silver_products": silver.start_products,
    "sentiment_reviews": sentiment.start,
    "window_sentiment": windows.start,
}


def start(spark, name):
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", name)   # mỗi query 1 pool (FAIR)
    q = STARTERS[name](spark)
    log.info("Đã chạy query %s", name)
    return q


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")
    spark = get_spark("tiki-pipeline")
    silver.ensure_tables(spark)          # Q3 đọc silver, Q4 đọc sentiment: bảng phải có trước
    sentiment.ensure_table(spark)

    running = {name: start(spark, name) for name in STARTERS}
    while True:
        try:
            spark.streams.awaitAnyTermination()
        except Exception as e:                     # StreamingQueryException
            log.error("Có query bị lỗi: %s", str(e).splitlines()[0])
        spark.streams.resetTerminated()
        for name, q in list(running.items()):
            if not q.isActive:
                log.warning("Query %s đã dừng, khởi động lại sau 30 giây", name)
                time.sleep(30)
                running[name] = start(spark, name)


if __name__ == "__main__":
    main()
```

Chạy toàn bộ:

```bash
docker compose up -d kafka kafka-init postgres spark-master spark-worker grafana
docker compose exec -T postgres psql -U tiki -d tiki < infra/postgres/init.sql
docker compose exec spark-worker python3 -m src.sentiment.train            # 1 lần
docker compose exec -d spark-master /opt/spark/bin/spark-submit src/streaming/main.py
python -m src.ingestion.replay_producer --what products --rate 2000
python -m src.ingestion.replay_producer --rate 300 --rounds 0
```

Theo dõi tại Spark UI `http://localhost:4040` (tab Structured Streaming) và Grafana `http://localhost:3000`.

---

## 16. `infra/postgres/views.sql` — tạo mới

Áp bằng `docker compose exec -T postgres psql -U tiki -d tiki < infra/postgres/views.sql`. Muốn tự chạy lần đầu thì mount thêm vào `docker-entrypoint-initdb.d/02-views.sql`.

```sql
-- Cửa sổ realtime: tỉ lệ + cờ cửa sổ ít review + độ trễ
CREATE OR REPLACE VIEW v_sentiment_live AS
SELECT window_start, window_end, n, n_mismatch, avg_score,
       n_pos::float        / NULLIF(n, 0) AS pos_ratio_model,
       n_rating_pos::float / NULLIF(n, 0) AS pos_ratio_rating,
       n < 30                             AS low_n,                 -- ít hơn 30 review: sai số khoảng ±14 điểm %
       EXTRACT(EPOCH FROM updated_at - last_ingest_ts) AS lag_s
FROM live_sentiment;

-- Review mà model rất chắc ngược với số sao
CREATE OR REPLACE VIEW v_mismatch_recent AS
SELECT review_id, product_id, rating, sentiment_score, left(content, 200) AS content, ingest_ts
FROM tiki_reviews
WHERE is_mismatch
ORDER BY ingest_ts DESC
LIMIT 200;

-- Sản phẩm bị chê nhiều trong 24 giờ qua (theo model)
CREATE OR REPLACE VIEW v_product_negative_24h AS
SELECT r.product_id, p.name, count(*) AS n_scored,
       avg((r.predicted_sentiment = 'negative')::int) AS neg_ratio_model,
       avg((r.rating <= 2)::int)                     AS neg_ratio_rating
FROM tiki_reviews r
LEFT JOIN LATERAL (SELECT name FROM tiki_products p
                   WHERE p.product_id = r.product_id ORDER BY crawled_at DESC LIMIT 1) p ON true
WHERE r.predicted_sentiment IS NOT NULL AND r.ingest_ts > now() - interval '24 hours'
GROUP BY r.product_id, p.name
HAVING count(*) >= 5;

-- Sức khỏe pipeline
CREATE OR REPLACE VIEW v_pipeline_health AS
SELECT (SELECT max(updated_at) FROM live_sentiment)                               AS last_window_update,
       (SELECT max(ingest_ts) FROM tiki_reviews)                                   AS last_review_ingest,
       (SELECT count(*) FROM tiki_reviews)                                         AS n_reviews,
       (SELECT count(*) FROM tiki_reviews WHERE predicted_sentiment IS NOT NULL)   AS n_scored;
```

Các timestamp đều lưu theo UTC (Spark `session.timeZone = UTC`, container Postgres mặc định UTC), nên so với `now()` không bị lệch múi giờ.

---

## 17. Dashboard Grafana — tạo mới

Cách nhanh nhất: dựng trong giao diện rồi xuất ra file.
1. Mở `http://localhost:3000` (vào thẳng, quyền Admin) → Dashboards → New → chọn datasource **PostgreSQL** (uid `pg`, đã cấu hình sẵn).
2. Tạo các panel dưới đây, đặt time range `Last 30 minutes`, refresh `5s`.
3. Share → Export → bỏ chọn "Export for sharing externally" → lưu JSON vào `infra/grafana/dashboards/pipeline.json`. Grafana tự nạp file này mỗi lần khởi động.

Tham khảo cấu trúc JSON ở `infra/grafana/dashboards/sentiment.json` (dashboard của benchmark).

| Panel | Kiểu | SQL |
|---|---|---|
| Tỉ lệ tích cực: model và số sao | Time series | `SELECT window_start AS time, pos_ratio_model AS "Model", pos_ratio_rating AS "Số sao 4–5" FROM v_sentiment_live WHERE $__timeFilter(window_start) AND NOT low_n ORDER BY 1` |
| Số review mỗi cửa sổ | Time series (bars) | `SELECT window_start AS time, n AS "review", n_mismatch AS "lệch sao" FROM live_sentiment WHERE $__timeFilter(window_start) ORDER BY 1` |
| Độ trễ Kafka → dashboard | Time series | `SELECT window_start AS time, lag_s AS "trễ (s)" FROM v_sentiment_live WHERE $__timeFilter(window_start) ORDER BY 1` |
| Dashboard cập nhật cách đây | Stat (đơn vị s) | `SELECT EXTRACT(EPOCH FROM now() - last_window_update) FROM v_pipeline_health` |
| Số review đã chấm / tổng | Stat | `SELECT n_scored, n_reviews FROM v_pipeline_health` |
| Review lệch số sao mới nhất | Table | `SELECT ingest_ts AS time, rating, round(sentiment_score::numeric, 2) AS score, content FROM v_mismatch_recent LIMIT 20` |
| Sản phẩm bị chê nhiều 24 giờ | Table | `SELECT name, n_scored, round(neg_ratio_model::numeric, 2) AS neg_model, round(neg_ratio_rating::numeric, 2) AS neg_sao FROM v_product_negative_24h ORDER BY neg_ratio_model DESC LIMIT 15` |
| Brand theo tháng (gold) | Table | `SELECT brand_name, month, n_reviews, avg_rating, round(neg_ratio_model::numeric, 3) AS neg_model FROM gold_brand_monthly WHERE n_reviews >= 50 ORDER BY month DESC, n_reviews DESC LIMIT 50` |

Panel "Tỉ lệ tích cực": đặt trục Y từ 0 đến 1 (unit `percentunit`) để không phóng to dao động nhỏ.

---

## 18. `src/batch/gold.py` — tạo mới

```python
"""Spark batch: silver + sentiment -> gold (Delta) -> Postgres. Chạy định kỳ (15–60 phút).

    docker compose exec spark-master /opt/spark/bin/spark-submit src/batch/gold.py
"""
import psycopg2
from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common import config
from src.common.spark import get_spark

ROUND_OFFSET = 10**10


def load(spark):
    # các vòng replay sinh review_id khác nhau cho cùng một review gốc -> chỉ giữ 1 bản để không đếm trùng
    reviews = (spark.read.format("delta").load(config.SILVER_REVIEWS)
               .withColumn("orig_id", F.col("review_id") % ROUND_OFFSET)
               .dropDuplicates(["orig_id"]))
    sent = (spark.read.format("delta").load(config.SENTIMENT_REVIEWS)
            .filter(F.col("model_name") == config.MODEL_NAME)
            .select("review_id", "predicted_sentiment", "is_mismatch")
            .dropDuplicates(["review_id"]))
    return reviews.join(sent, "review_id", "left")


def neg_model():
    # chỉ tính trên review có nhãn model; avg bỏ qua NULL
    return F.avg(F.when(F.col("predicted_sentiment").isNotNull(),
                        (F.col("predicted_sentiment") == "negative").cast("int")))


def product_daily(df):
    return (df.groupBy("product_id", F.to_date("created_at").alias("d"))
            .agg(F.count("*").alias("n_reviews"),
                 F.avg("rating").alias("avg_rating"),
                 F.avg((F.col("rating") <= 2).cast("int")).alias("neg_ratio_rating"),
                 F.count("predicted_sentiment").alias("n_scored"),
                 neg_model().alias("neg_ratio_model"),
                 F.coalesce(F.sum(F.col("is_mismatch").cast("int")), F.lit(0)).alias("n_mismatch")))


def brand_monthly(df, products):
    latest = (products.withColumn("rn", F.row_number().over(
                  Window.partitionBy("product_id").orderBy(F.col("crawled_at").desc())))
              .filter("rn = 1").select("product_id", "brand_name"))
    return (df.join(latest, "product_id", "left")
            .withColumn("brand_name", F.coalesce("brand_name", F.lit("(không rõ)")))
            .groupBy("brand_name", F.col("review_month").alias("month"))
            .agg(F.count("*").alias("n_reviews"),
                 F.avg("rating").alias("avg_rating"),
                 F.avg((F.col("rating") <= 2).cast("int")).alias("neg_ratio_rating"),
                 neg_model().alias("neg_ratio_model"),
                 F.avg(F.col("is_mismatch").cast("int")).alias("mismatch_ratio")))


def save(spark, df, path, pg_table):
    # Delta: overwrite tạo phiên bản mới, bản cũ vẫn xem được bằng time travel
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    df = spark.read.format("delta").load(path)
    cols = df.columns
    staging = f"{pg_table}_staging"
    (df.write.mode("overwrite").option("truncate", "true")
       .jdbc(config.PG_URL, staging, properties={"user": config.PG_USER, "password": config.PG_PASSWORD,
                                                 "driver": "org.postgresql.Driver"}))
    # thay bảng chính trong 1 giao dịch: dashboard chỉ thấy bản cũ hoặc bản mới, không thấy bảng rỗng
    with psycopg2.connect(host=config.PG_HOST, port=config.PG_PORT, dbname=config.PG_DB,
                          user=config.PG_USER, password=config.PG_PASSWORD) as conn, conn.cursor() as cur:
        cur.execute(f"TRUNCATE {pg_table}; "
                    f"INSERT INTO {pg_table} ({', '.join(cols)}) SELECT {', '.join(cols)} FROM {staging};")


def main():
    spark = get_spark("tiki-gold")
    df = load(spark).cache()
    save(spark, product_daily(df), config.GOLD_PRODUCT_DAILY, "gold_product_daily")
    products = spark.read.format("delta").load(config.SILVER_PRODUCTS)
    save(spark, brand_monthly(df, products), config.GOLD_BRAND_MONTHLY, "gold_brand_monthly")
    spark.stop()


if __name__ == "__main__":
    main()
```

Đây là phép có **shuffle** thật (join + groupBy toàn bộ lịch sử), nên dùng job này để benchmark thời gian chạy theo số worker (`docker compose up -d --scale spark-worker=N`).

---

## 19. `src/batch/maintenance.py` — tạo mới

```python
"""OPTIMIZE (gom file nhỏ) + VACUUM (xóa file cũ không còn dùng) cho các bảng Delta. Chạy mỗi ngày.

    docker compose exec spark-master /opt/spark/bin/spark-submit src/batch/maintenance.py
"""
import argparse

from delta.tables import DeltaTable

from src.common import config
from src.common.spark import get_spark

TABLES = [config.BRONZE_REVIEWS, config.BRONZE_PRODUCTS, config.SILVER_REVIEWS, config.SILVER_PRODUCTS,
          config.QUARANTINE_REVIEWS, config.SENTIMENT_REVIEWS]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--retain-hours", type=int, default=168)     # Delta không cho dưới 168 nếu không tắt kiểm tra
    args = ap.parse_args()
    spark = get_spark("tiki-maintenance")
    for path in TABLES:
        if not DeltaTable.isDeltaTable(spark, path):
            continue
        t = DeltaTable.forPath(spark, path)
        m = t.optimize().executeCompaction().select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
        t.vacuum(args.retain_hours)
        print(f"{path}: gom {m.numFilesRemoved} file -> {m.numFilesAdded} file")
    spark.stop()


if __name__ == "__main__":
    main()
```

`OPTIMIZE` chỉ sắp xếp lại file (`dataChange=false`), nên Q3 và Q4 đang đọc stream không bị ảnh hưởng.

---

## 20. Đo độ trễ end-to-end cho báo cáo

Chạy producer ở một tốc độ cố định khoảng 10 phút, rồi lấy phân vị độ trễ của các cửa sổ:

```sql
SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY lag_s) AS p50_p95_p99
FROM v_sentiment_live
WHERE window_start > now() - interval '10 minutes' AND NOT low_n;
```

`lag_s` = lúc cửa sổ được ghi vào Postgres trừ thời điểm review mới nhất của cửa sổ vào Kafka. Đây là độ trễ của **dữ liệu mới nhất**, gần với độ trễ người xem cảm nhận trên dashboard. Cách đo chính xác từng message như benchmark (`src/bench/analyze.py`) cần ghi lại offset từng batch, chỉ làm nếu báo cáo cần.

Lặp lại ở 100, 300, 1000 message/giây và với 1, 2 worker để có bảng so sánh.

---

## 21. Dọn dẹp và `README.md`

| Việc | Ghi chú |
|---|---|
| Xóa `SCHEMA_VERSION` khỏi `config.py` | Đã nêu ở bước 1 |
| `prepare.load_csv` | Xóa nếu không dùng |
| `src/bench/` | Giữ lại làm bằng chứng benchmark cho báo cáo. Không import từ code pipeline |
| `social-media-sentiment-analysis-/` | Repo tham khảo, không phải code của dự án. Thêm vào `.gitignore` hoặc xóa sau khi đã chép `teencode.csv` |
| `.gitignore` | Đã có `data/`, nên `data/models/` không bị commit. Nếu muốn commit model nhỏ (6 MB) thì để ở chỗ khác, ví dụ `models/` |
| `README.md` | Sơ đồ ở `PIPELINE.md` mục 0 + khối lệnh chạy ở bước 15 + link tới `docs/` |
