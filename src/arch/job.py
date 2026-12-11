"""So sánh Kappa và Lambda trên cùng một luồng review (model ML chấm sentiment + cửa sổ 10 giây).

    spark-submit src/arch/job.py --arch kappa|lambda --model nb|lr|svm --run <tên>

KAPPA  : một luồng duy nhất. Mỗi micro-batch: chạy model -> loại trùng theo review_id (trong cùng
         giao dịch ghi) -> cộng vào cửa sổ. Dashboard đọc thẳng bảng cửa sổ này.
SERVING: luồng KHÔNG chạy model, chỉ lưu review thô vào Postgres (arch_raw). Model chạy ở serving
         layer mỗi lần dashboard truy vấn (src/arch/reader.py).
LAMBDA : speed layer = cùng luồng đó nhưng KHÔNG loại trùng (nhanh, gần đúng)
         batch layer  = cứ --batch-every giây: đọc lại TOÀN BỘ dữ liệu gốc (master dataset), loại trùng,
                        chấm lại bằng model, tính lại mọi cửa sổ -> batch view
         serving      = cửa sổ cũ hơn mốc cutoff lấy từ batch view, mới hơn lấy từ speed layer
LAMBDA2: như LAMBDA nhưng batch layer chạy trên cụm Spark riêng, code riêng (src/arch/batch_job.py)

Cả hai đều lưu dữ liệu gốc (kèm bản trùng) ra /data/lake/arch/<run>/master để so sánh công bằng.
Kết quả đo: /data/bench/arch/<run>/lat.csv (độ trễ từng message) + các bảng arch_* trong Postgres.
"""
import argparse
import os
import threading
import time

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

PG = dict(host="postgres", dbname="tiki", user="tiki", password="tiki")
TOPIC = "tiki.reviews.arch"
MSG = "review_id BIGINT, rating INT, content STRING, sent_ms BIGINT, phase STRING"
WIN_S = 10
READY, STOP, FINAL, FINAL_DONE, DONE = (f"/tmp/arch_{x}" for x in ("ready", "stop", "final", "final_done", "done"))

DDL = """
CREATE TABLE IF NOT EXISTS arch_seen (run_id TEXT, review_id BIGINT, PRIMARY KEY (run_id, review_id));
CREATE TABLE IF NOT EXISTS arch_rt (run_id TEXT, window_start TIMESTAMPTZ, n INT, n_pos INT,
                                    PRIMARY KEY (run_id, window_start));
CREATE TABLE IF NOT EXISTS arch_bv (run_id TEXT, window_start TIMESTAMPTZ, n INT, n_pos INT,
                                    PRIMARY KEY (run_id, window_start));
CREATE TABLE IF NOT EXISTS arch_cutoff (run_id TEXT PRIMARY KEY, cutoff TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS arch_batches (run_id TEXT, batch_id BIGINT, n_rows INT, n_agg INT,
                                         committed TIMESTAMPTZ, PRIMARY KEY (run_id, batch_id));
CREATE TABLE IF NOT EXISTS arch_batchruns (run_id TEXT, run_no INT, started TIMESTAMPTZ, duration_s REAL,
                                           unique_rows INT, cutoff TIMESTAMPTZ, final BOOLEAN);
CREATE TABLE IF NOT EXISTS arch_raw (run_id TEXT, review_id BIGINT, rating INT, content TEXT, event_ts TIMESTAMPTZ,
                                     PRIMARY KEY (run_id, review_id));
CREATE INDEX IF NOT EXISTS arch_raw_ts ON arch_raw (run_id, event_ts);
CREATE TABLE IF NOT EXISTS arch_snap (run_id TEXT, snap_ts TIMESTAMPTZ, window_start TIMESTAMPTZ, n INT, n_pos INT);
"""


def pg():
    return psycopg2.connect(**PG)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arch", choices=["kappa", "lambda", "lambda2", "serving"], required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--run", required=True)
    ap.add_argument("--batch-every", type=int, default=60)
    ap.add_argument("--max-offsets", type=int, default=20000)
    args = ap.parse_args()
    run, arch = args.run, args.arch
    master = f"/data/lake/arch/{run}/master"
    out = f"/data/bench/arch/{run}"
    os.makedirs(master, exist_ok=True)
    os.makedirs(out, exist_ok=True)
    for f in (READY, STOP, FINAL, FINAL_DONE, DONE):
        if os.path.exists(f):
            os.remove(f)

    spark = (SparkSession.builder.appName(f"arch-{arch}-{args.model}")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.scheduler.mode", "FAIR")          # batch layer không chặn hẳn speed layer
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.executorEnv.OMP_NUM_THREADS", "1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    with pg() as conn, conn.cursor() as cur:
        cur.execute(DDL)
        for t in ("arch_seen", "arch_rt", "arch_bv", "arch_cutoff", "arch_batches", "arch_batchruns", "arch_snap", "arch_raw"):
            cur.execute(f"DELETE FROM {t} WHERE run_id = %s", (run,))

    model = args.model

    @pandas_udf("boolean")
    def predict(content: pd.Series) -> pd.Series:
        from src.bench import models                     # nạp 1 lần mỗi Python worker
        return pd.Series(models.get(model).predict(content.fillna("").tolist())[0])

    spark.createDataFrame([("hàng tốt",)] * 64, "content string").repartition(2).select(predict("content")).collect()

    scored = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "kafka:19092")
              .option("subscribe", TOPIC)
              .option("startingOffsets", "latest")
              .option("maxOffsetsPerTrigger", args.max_offsets)
              .option("failOnDataLoss", "false")
              .load()
              .select(F.from_json(F.col("value").cast("string"), MSG).alias("m"), F.col("timestamp").alias("event_ts"))
              .select("m.*", "event_ts"))
    if arch != "serving":                                  # serving: model không chạy trong luồng
        scored = scored.withColumn("is_positive", predict("content"))
    lat_file = open(f"{out}/lat.csv", "a")

    def window_rows(b):
        w = pd.to_datetime(b["event_ts"]).dt.floor(f"{WIN_S}s")
        g = b.assign(w=w).groupby("w").agg(n=("review_id", "size"), n_pos=("is_positive", "sum")).reset_index()
        return [(run, r.w.to_pydatetime(), int(r.n), int(r.n_pos)) for r in g.itertuples()]

    def speed_batch(df, batch_id):
        rows = df.collect()
        if not rows:
            return
        b = pd.DataFrame([r.asDict() for r in rows])
        tmp = f"{master}/.b{batch_id:07d}.parquet"                    # dữ liệu gốc, giữ cả bản trùng
        b[["review_id", "rating", "content", "event_ts", "phase"]].to_parquet(
            tmp, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)   # Spark không đọc được ns
        os.replace(tmp, f"{master}/b{batch_id:07d}.parquet")
        with pg() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM arch_batches WHERE run_id = %s AND batch_id = %s", (run, batch_id))
            if cur.fetchone():
                return
            if arch == "serving":                                      # chỉ lưu thô, loại trùng theo khóa
                first = b.sort_values("event_ts").drop_duplicates("review_id")
                execute_values(cur, "INSERT INTO arch_raw VALUES %s ON CONFLICT DO NOTHING",
                               [(run, int(r.review_id), int(r.rating), r.content, r.event_ts.to_pydatetime())
                                for r in first.itertuples()])
                agg = b.iloc[:0]
            elif arch == "kappa":                                      # loại trùng xuyên mọi batch
                first = b.sort_values("event_ts").drop_duplicates("review_id")
                new = execute_values(cur, "INSERT INTO arch_seen VALUES %s ON CONFLICT DO NOTHING RETURNING review_id",
                                     [(run, int(x)) for x in first["review_id"]], fetch=True)
                agg = first[first["review_id"].isin({x[0] for x in new})]
            else:                                                      # speed layer của Lambda: không loại trùng
                agg = b
            if len(agg):
                execute_values(cur, """INSERT INTO arch_rt AS t VALUES %s ON CONFLICT (run_id, window_start)
                                       DO UPDATE SET n = t.n + EXCLUDED.n, n_pos = t.n_pos + EXCLUDED.n_pos""",
                               window_rows(agg))
            cur.execute("INSERT INTO arch_batches VALUES (%s, %s, %s, %s, clock_timestamp())",
                        (run, batch_id, len(b), len(agg)))
        now_ms = time.time() * 1000
        lat_file.write("".join(f"{p},{now_ms - s:.0f}\n" for p, s in zip(b["phase"], b["sent_ms"])))
        lat_file.flush()

    q = (scored.writeStream.queryName("speed").foreachBatch(speed_batch)
         .option("checkpointLocation", f"/tmp/arch_ckpt_{run}").start())

    stop = threading.Event()

    def batch_layer(run_no, final=False):
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", "batch")
        t0 = time.time()
        raw = spark.read.parquet(master)
        first = raw.groupBy("review_id").agg(F.min("event_ts").alias("event_ts"), F.first("content").alias("content"))
        g = (first.withColumn("is_positive", predict("content"))
             .groupBy(F.window("event_ts", f"{WIN_S} seconds").start.alias("w"))
             .agg(F.count("*").alias("n"), F.sum(F.col("is_positive").cast("int")).alias("n_pos"))
             .collect())
        if not g:
            return
        last = max(r.w for r in g)
        # cửa sổ cuối và cửa sổ ngay trước có thể còn dữ liệu đang trên đường tới -> để speed layer lo
        cutoff = last if final else last - pd.Timedelta(seconds=WIN_S)
        with pg() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM arch_bv WHERE run_id = %s", (run,))
            execute_values(cur, "INSERT INTO arch_bv VALUES %s",
                           [(run, r.w, r.n, r.n_pos) for r in g if final or r.w < cutoff])
            cur.execute("""INSERT INTO arch_cutoff VALUES (%s, %s) ON CONFLICT (run_id)
                           DO UPDATE SET cutoff = EXCLUDED.cutoff""",
                        (run, cutoff + pd.Timedelta(seconds=WIN_S) if final else cutoff))
            cur.execute("INSERT INTO arch_batchruns VALUES (%s, %s, to_timestamp(%s), %s, %s, %s, %s)",
                        (run, run_no, t0, time.time() - t0, sum(r.n for r in g), cutoff, final))
        print(f"[arch] batch layer #{run_no}: {time.time() - t0:.1f}s, {sum(r.n for r in g)} review", flush=True)

    def batch_loop():
        run_no, nxt = 0, time.time() + args.batch_every
        while not stop.is_set():
            if os.path.exists(FINAL):
                run_no += 1
                try:
                    batch_layer(run_no, final=True)
                except Exception as e:
                    print("[arch] batch layer lần cuối lỗi:", e, flush=True)
                open(FINAL_DONE, "w").close()
                return
            if time.time() >= nxt and os.listdir(master):
                run_no += 1
                try:
                    batch_layer(run_no)
                except Exception as e:                         # vd. đọc trúng lúc đang ghi file
                    print("[arch] batch layer lỗi:", e, flush=True)
                nxt = time.time() + args.batch_every
            time.sleep(0.5)

    def snapshot_loop():
        """Mỗi 5 giây chụp lại con số dashboard đang hiển thị, để sau so với số đúng."""
        conn = pg()
        conn.autocommit = True
        cur = conn.cursor()
        sql = ("INSERT INTO arch_snap SELECT run_id, clock_timestamp(), window_start, n, n_pos FROM arch_rt WHERE run_id = %(r)s"
               if arch == "kappa" else
               """INSERT INTO arch_snap
                  SELECT run_id, clock_timestamp(), window_start, n, n_pos FROM arch_bv
                   WHERE run_id = %(r)s AND window_start < (SELECT cutoff FROM arch_cutoff WHERE run_id = %(r)s)
                  UNION ALL
                  SELECT run_id, clock_timestamp(), window_start, n, n_pos FROM arch_rt
                   WHERE run_id = %(r)s AND window_start >= coalesce(
                         (SELECT cutoff FROM arch_cutoff WHERE run_id = %(r)s), '-infinity'::timestamptz)""")
        while not stop.is_set():
            cur.execute(sql, {"r": run})
            time.sleep(5)

    threads = [] if arch == "serving" else [threading.Thread(target=snapshot_loop, daemon=True)]
    if arch == "lambda":
        threads.append(threading.Thread(target=batch_loop, daemon=True))
    for t in threads:
        t.start()
    open(READY, "w").close()
    print(f"[arch] {arch}/{model} sẵn sàng", flush=True)

    while q.isActive and not os.path.exists(STOP):
        if arch == "lambda2" and os.path.exists(FINAL) and not os.path.exists(FINAL_DONE):
            open(f"/data/lake/arch/{run}/final", "w").close()       # chuyển lệnh sang cụm batch riêng
            if os.path.exists(f"/data/lake/arch/{run}/final_done"):
                open(FINAL_DONE, "w").close()
        elif arch != "lambda" and os.path.exists(FINAL) and not os.path.exists(FINAL_DONE):
            open(FINAL_DONE, "w").close()
        time.sleep(0.5)
    stop.set()
    if q.isActive:
        q.stop()
    if q.exception():
        print("[arch] lỗi:", q.exception(), flush=True)
    lat_file.close()
    open(DONE, "w").close()
    spark.stop()


if __name__ == "__main__":
    main()
