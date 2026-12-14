"""Job streaming của bản demo: Kafka -> model LR (pandas_udf, chạy trên executor) -> Postgres.

Mỗi micro-batch:
  1. đọc review mới từ Kafka, chạy model sentiment cho từng review
  2. gom theo cửa sổ 10 giây (theo thời điểm vào Kafka). Batch đã được collect về driver để ghi từng
     review, nên gom luôn bằng pandas trên driver thay vì chạy thêm một job groupBy của Spark
     (job thứ hai làm mỗi batch chậm thêm khoảng 1 giây). Kết quả từng batch được cộng dồn vào Postgres.
  3. ghi vào Postgres trong MỘT giao dịch: từng review + cộng dồn cửa sổ + thông tin batch.
     batch_id đã ghi rồi thì bỏ qua, nên Spark chạy lại batch cũng không cộng trùng.

Thường được app.py khởi động; chạy tay:
    docker compose exec spark-master /opt/spark/bin/spark-submit src/demo/stream_job.py
"""
import argparse
import os
import time

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

from src.demo.common import PG, READY, STOP, TOPIC

MSG = "msg_id BIGINT, review_id BIGINT, product_id BIGINT, rating INT, content STRING, sent_ms BIGINT"
WINDOW_S = 10

DDL = """
CREATE TABLE IF NOT EXISTS demo_reviews (
    msg_id      BIGINT PRIMARY KEY,
    review_id   BIGINT,
    product_id  BIGINT,
    rating      SMALLINT,
    content     TEXT,
    is_positive BOOLEAN,
    score       REAL,          -- xác suất tích cực theo model
    is_mismatch BOOLEAN,       -- model rất chắc ngược với số sao
    event_ts    TIMESTAMPTZ,   -- lúc vào Kafka
    sent_at     TIMESTAMPTZ,   -- lúc producer gửi
    batch_id    BIGINT,
    stored_at   TIMESTAMPTZ DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS demo_reviews_stored ON demo_reviews (stored_at);
CREATE TABLE IF NOT EXISTS demo_window (
    window_start TIMESTAMPTZ PRIMARY KEY,
    n            INT,
    n_pos        INT,
    n_rating_pos INT,
    n_mismatch   INT,
    sum_score    DOUBLE PRECISION,
    updated_at   TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS demo_batches (
    batch_id   BIGINT PRIMARY KEY,
    n          INT,
    started    TIMESTAMPTZ,      -- foreachBatch bắt đầu
    scored     TIMESTAMPTZ,      -- đã đọc Kafka + chạy model xong
    committed  TIMESTAMPTZ       -- đã ghi xong vào Postgres
);
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-offsets", type=int, default=5000)
    args = ap.parse_args()
    for f in (READY, STOP):
        if os.path.exists(f):
            os.remove(f)

    spark = (SparkSession.builder.appName("tiki-demo")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.executorEnv.OMP_NUM_THREADS", "1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute(DDL)
        cur.execute("TRUNCATE demo_reviews, demo_window, demo_batches")   # mỗi lần chạy demo bắt đầu sạch

    @pandas_udf("is_positive boolean, score float")
    def predict(content: pd.Series) -> pd.DataFrame:
        from src.bench import models                     # import trên executor, model nạp 1 lần mỗi worker
        pos, score = models.get("lr").predict(content.fillna("").tolist())
        return pd.DataFrame({"is_positive": pos, "score": score})

    # nạp model vào các Python worker trước, để batch đầu không phải chờ
    (spark.createDataFrame([("hàng tốt",)] * 64, "content string").repartition(2)
     .select(predict("content").alias("p")).collect())

    score = F.col("p.score")
    scored = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "kafka:19092")
              .option("subscribe", TOPIC)
              .option("startingOffsets", "latest")
              .option("maxOffsetsPerTrigger", args.max_offsets)
              .option("failOnDataLoss", "false")
              .load()
              .select(F.from_json(F.col("value").cast("string"), MSG).alias("m"),
                      F.col("timestamp").alias("event_ts"))
              .select("m.*", "event_ts")
              .withColumn("p", predict("content"))
              .select("msg_id", "review_id", "product_id", "rating", "content",
                      F.col("p.is_positive").alias("is_positive"), score.alias("score"),
                      (((F.col("rating") >= 4) & (score <= 0.2)) | ((F.col("rating") <= 2) & (score >= 0.8)))
                      .alias("is_mismatch"),
                      "event_ts", "sent_ms"))

    def write_batch(df, batch_id):
        started = time.time()
        rows = df.collect()                                  # đọc Kafka + chạy model: 1 job Spark duy nhất
        if not rows:
            return
        b = pd.DataFrame([r.asDict() for r in rows])
        b["w"] = pd.to_datetime(b["event_ts"]).dt.floor(f"{WINDOW_S}s")
        b["rating_pos"] = b["rating"] >= 4
        windows = (b.groupby("w").agg(n=("msg_id", "size"), n_pos=("is_positive", "sum"),
                                      n_rating_pos=("rating_pos", "sum"), n_mismatch=("is_mismatch", "sum"),
                                      sum_score=("score", "sum"))
                   .reset_index())
        scored_at = time.time()

        with psycopg2.connect(**PG) as conn, conn.cursor() as cur:      # 1 giao dịch
            cur.execute("SELECT 1 FROM demo_batches WHERE batch_id = %s", (batch_id,))
            if cur.fetchone():
                return                                       # batch này đã ghi (Spark chạy lại) -> bỏ qua
            execute_values(cur, """
                INSERT INTO demo_reviews (msg_id, review_id, product_id, rating, content, is_positive, score,
                                          is_mismatch, event_ts, sent_at, batch_id)
                VALUES %s ON CONFLICT (msg_id) DO NOTHING""",
                [(r.msg_id, r.review_id, r.product_id, r.rating, r.content, r.is_positive, float(r.score),
                  r.is_mismatch, r.event_ts, pd.Timestamp(r.sent_ms, unit="ms", tz="UTC").to_pydatetime(),
                  batch_id) for r in rows],
                template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", page_size=1000)
            execute_values(cur, """
                INSERT INTO demo_window AS t (window_start, n, n_pos, n_rating_pos, n_mismatch, sum_score, updated_at)
                VALUES %s ON CONFLICT (window_start) DO UPDATE SET
                    n = t.n + EXCLUDED.n, n_pos = t.n_pos + EXCLUDED.n_pos,
                    n_rating_pos = t.n_rating_pos + EXCLUDED.n_rating_pos,
                    n_mismatch = t.n_mismatch + EXCLUDED.n_mismatch,
                    sum_score = t.sum_score + EXCLUDED.sum_score, updated_at = clock_timestamp()""",
                [(w.w.to_pydatetime(), int(w.n), int(w.n_pos), int(w.n_rating_pos), int(w.n_mismatch), float(w.sum_score))
                 for w in windows.itertuples()],
                template="(%s,%s,%s,%s,%s,%s,clock_timestamp())")
            cur.execute("INSERT INTO demo_batches VALUES (%s, %s, to_timestamp(%s), to_timestamp(%s), clock_timestamp())",
                        (batch_id, len(rows), started, scored_at))

    q = (scored.writeStream.queryName("demo")
         .foreachBatch(write_batch)
         .option("checkpointLocation", f"/tmp/demo_ckpt_{int(time.time())}")   # mỗi lần chạy 1 checkpoint mới
         .start())
    open(READY, "w").close()
    print("[demo] streaming đã chạy", flush=True)

    while q.isActive and not os.path.exists(STOP):
        time.sleep(1)
    if q.isActive:
        q.stop()
    if q.exception():
        print("[demo] lỗi:", q.exception(), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
