"""Job streaming đo latency: Kafka -> model sentiment (pandas_udf trên executor)
-> tổng hợp theo cửa sổ thời gian (watermark, stateful) -> upsert Postgres -> Grafana.

    docker compose exec spark-master spark-submit src/bench/stream_job.py --model phobert --run-id r1

Ghi lại để tính latency từng review (xem analyze.py):
    data/bench/runs/<run>/progress.jsonl   offset Kafka mà mỗi micro-batch đã đọc
    data/bench/runs/<run>/sink.jsonl       thời điểm mỗi batch commit xong vào Postgres
"""
import argparse
import json
import os
import time

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.streaming import StreamingQueryListener

PG = dict(host="postgres", dbname="tiki", user="tiki", password="tiki")
DDL = """
CREATE TABLE IF NOT EXISTS sentiment_window (
    run_id       TEXT,
    window_start TIMESTAMPTZ,
    window_end   TIMESTAMPTZ,
    model        TEXT,
    n            INT,        -- số review trong cửa sổ
    n_pos        INT,        -- model cho là tích cực
    pos_ratio    REAL,
    avg_score    REAL,
    n_rating_pos INT,        -- 4-5 sao
    n_mismatch   INT,        -- model và số sao nói ngược nhau
    newest_sent  TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (run_id, window_start)
);
CREATE TABLE IF NOT EXISTS stream_batches (
    run_id        TEXT,
    batch_id      BIGINT,
    model         TEXT,
    started       TIMESTAMPTZ,
    duration_ms   INT,
    input_rows    INT,
    input_rps     REAL,
    processed_rps REAL,
    sink_commit   TIMESTAMPTZ,
    freshness_ms  INT,       -- commit - lúc gửi review mới nhất trong batch
    PRIMARY KEY (run_id, batch_id)
);
"""
MSG = "review_id BIGINT, product_id BIGINT, rating INT, content STRING, sent_ms BIGINT, phase STRING"


def pg():
    conn = psycopg2.connect(**PG)
    conn.autocommit = True
    return conn


class Progress(StreamingQueryListener):
    """Chạy trên driver sau mỗi micro-batch: lưu offset + thời gian để tính latency."""

    def __init__(self, run_dir, run_id, model):
        self.f = open(f"{run_dir}/progress.jsonl", "a")
        self.run_id, self.model = run_id, model
        self.conn = pg()

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        self.f.write(p.json + "\n")
        self.f.flush()
        with self.conn.cursor() as cur:
            cur.execute("""
                INSERT INTO stream_batches (run_id, batch_id, model, started, duration_ms, input_rows, input_rps, processed_rps)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, batch_id) DO UPDATE SET started = EXCLUDED.started,
                    duration_ms = EXCLUDED.duration_ms, input_rows = EXCLUDED.input_rows,
                    input_rps = EXCLUDED.input_rps, processed_rps = EXCLUDED.processed_rps""",
                (self.run_id, p.batchId, self.model, p.timestamp, p.durationMs.get("triggerExecution"),
                 p.numInputRows, p.inputRowsPerSecond, p.processedRowsPerSecond))

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        self.f.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default="tiki.reviews.bench")
    ap.add_argument("--window", default="10 seconds")
    ap.add_argument("--watermark", default="5 seconds")
    ap.add_argument("--max-offsets", type=int, default=5000)
    ap.add_argument("--duration", type=int, default=900, help="giới hạn an toàn, thường dừng bằng file stop")
    args = ap.parse_args()

    run_dir = f"/data/bench/runs/{args.run_id}"
    os.makedirs(run_dir, exist_ok=True)
    spark = (SparkSession.builder.appName(f"bench-{args.model}")
             .config("spark.sql.shuffle.partitions", "2")      # = số core, tránh task rỗng ở bước tổng hợp
             .config("spark.executorEnv.MODEL_THREADS", "1")
             .config("spark.executorEnv.OMP_NUM_THREADS", "1")
             .config("spark.executorEnv.HF_HUB_OFFLINE", "1")
             .config("spark.executorEnv.TOKENIZERS_PARALLELISM", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    with pg() as conn, conn.cursor() as cur:
        cur.execute(DDL)

    model = args.model

    @pandas_udf("is_positive boolean, score float")
    def predict(content: pd.Series) -> pd.DataFrame:
        from src.bench import models                           # import trên executor
        pos, score = models.get(model).predict(content.fillna("").tolist())
        return pd.DataFrame({"is_positive": pos, "score": score})

    # nạp model vào các Python worker trước khi stream chạy, để batch đầu không gánh thời gian load
    t = time.time()
    (spark.createDataFrame([("hàng tốt",)] * 64, "content string").repartition(2)
     .select(predict("content").alias("p")).collect())
    print(f"[bench] nạp model {model} trên executor: {time.time() - t:.1f}s", flush=True)

    reviews = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", "kafka:19092")
               .option("subscribe", args.topic)
               .option("startingOffsets", "latest")
               .option("maxOffsetsPerTrigger", args.max_offsets)
               .load()
               .select(F.from_json(F.col("value").cast("string"), MSG).alias("m"),
                       F.col("timestamp").alias("event_ts"))   # thời điểm producer gửi (CreateTime)
               .select("m.*", "event_ts"))

    scored = (reviews.withColumn("p", predict("content"))
              .select("*", "p.is_positive", "p.score").drop("p"))

    windows = (scored.withWatermark("event_ts", args.watermark)
               .groupBy(F.window("event_ts", args.window))
               .agg(F.count("*").alias("n"),
                    F.sum(F.col("is_positive").cast("int")).alias("n_pos"),
                    F.avg("score").alias("avg_score"),
                    F.sum((F.col("rating") >= 4).cast("int")).alias("n_rating_pos"),
                    F.sum((F.col("is_positive") != (F.col("rating") >= 4)).cast("int")).alias("n_mismatch"),
                    F.max("sent_ms").alias("newest_sent_ms")))

    sink_log = open(f"{run_dir}/sink.jsonl", "a")
    conn = pg()

    def upsert(batch_df, batch_id):
        rows = batch_df.collect()                              # chỉ vài cửa sổ mỗi batch, nhỏ
        if not rows:
            return
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO sentiment_window (run_id, window_start, window_end, model, n, n_pos, pos_ratio,
                    avg_score, n_rating_pos, n_mismatch, newest_sent)
                VALUES %s
                ON CONFLICT (run_id, window_start) DO UPDATE SET
                    n = EXCLUDED.n, n_pos = EXCLUDED.n_pos, pos_ratio = EXCLUDED.pos_ratio,
                    avg_score = EXCLUDED.avg_score, n_rating_pos = EXCLUDED.n_rating_pos,
                    n_mismatch = EXCLUDED.n_mismatch, newest_sent = EXCLUDED.newest_sent, updated_at = now()""",
                [(args.run_id, r.window.start, r.window.end, model, r.n, r.n_pos, r.n_pos / r.n,
                  r.avg_score, r.n_rating_pos, r.n_mismatch, pd.Timestamp(r.newest_sent_ms, unit="ms", tz="UTC"))
                 for r in rows])
        commit_ms = time.time() * 1000                          # autocommit: dữ liệu đã thấy được từ Grafana
        freshness = commit_ms - max(r.newest_sent_ms for r in rows)
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO stream_batches (run_id, batch_id, model, sink_commit, freshness_ms)
                VALUES (%s, %s, %s, to_timestamp(%s / 1000.0), %s)
                ON CONFLICT (run_id, batch_id) DO UPDATE SET sink_commit = EXCLUDED.sink_commit,
                    freshness_ms = EXCLUDED.freshness_ms""",
                (args.run_id, batch_id, model, commit_ms, int(freshness)))
        sink_log.write(json.dumps({"batch_id": batch_id, "commit_ms": commit_ms}) + "\n")
        sink_log.flush()

    spark.streams.addListener(Progress(run_dir, args.run_id, model))
    query = (windows.writeStream.outputMode("update")          # mỗi batch đẩy giá trị mới của cửa sổ đang mở
             .foreachBatch(upsert)
             .option("checkpointLocation", f"/data/lake/_checkpoints/bench/{args.run_id}")
             .start())
    open(f"{run_dir}/started", "w").close()
    deadline = time.time() + args.duration                    # dừng khi có file "stop" hoặc hết giờ
    while query.isActive and time.time() < deadline and not os.path.exists(f"{run_dir}/stop"):
        query.awaitTermination(2)
    query.stop()
    open(f"{run_dir}/done", "w").close()
    print("[bench] xong", args.run_id, flush=True)


if __name__ == "__main__":
    main()
