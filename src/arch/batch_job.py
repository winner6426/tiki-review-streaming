"""Batch layer của Lambda chạy trên CỤM SPARK RIÊNG (container spark-batch), bộ code riêng.

    spark-submit --master local[2] src/arch/batch_job.py --run <tên> --model lr [--batch-every 60]

Speed layer vẫn là src/arch/job.py --arch lambda2 (giống lambda nhưng không có thread batch layer).
Hai bên chỉ dùng chung: thư mục dữ liệu gốc /data/lake/arch/<run>/master (volume lake) và Postgres.
Điều khiển qua file trong /data/lake/arch/<run>/: final (chạy lần cuối) -> final_done.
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

PG = dict(host="postgres", dbname="tiki", user="tiki", password="tiki")
WIN_S = 10


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--batch-every", type=int, default=60)
    args = ap.parse_args()
    run, model = args.run, args.model
    base = f"/data/lake/arch/{run}"
    master = f"{base}/master"
    final_f, final_done = f"{base}/final", f"{base}/final_done"

    spark = (SparkSession.builder.appName(f"arch-batch-{model}")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.executorEnv.OMP_NUM_THREADS", "1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    @pandas_udf("boolean")
    def predict(content: pd.Series) -> pd.Series:
        from src.bench import models
        return pd.Series(models.get(model).predict(content.fillna("").tolist())[0])

    def batch_layer(run_no, final=False):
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
        cutoff = last if final else last - pd.Timedelta(seconds=WIN_S)
        with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM arch_bv WHERE run_id = %s", (run,))
            execute_values(cur, "INSERT INTO arch_bv VALUES %s",
                           [(run, r.w, r.n, r.n_pos) for r in g if final or r.w < cutoff])
            cur.execute("""INSERT INTO arch_cutoff VALUES (%s, %s) ON CONFLICT (run_id)
                           DO UPDATE SET cutoff = EXCLUDED.cutoff""",
                        (run, cutoff + pd.Timedelta(seconds=WIN_S) if final else cutoff))
            cur.execute("INSERT INTO arch_batchruns VALUES (%s, %s, to_timestamp(%s), %s, %s, %s, %s)",
                        (run, run_no, t0, time.time() - t0, sum(r.n for r in g), cutoff, final))
        print(f"[batch] #{run_no}: {time.time() - t0:.1f}s, {sum(r.n for r in g)} review", flush=True)

    # khởi động trước (nạp model, JVM) để lần chạy đầu không bị tính cả thời gian khởi động
    spark.createDataFrame([("hàng tốt",)] * 64, "content string").repartition(2).select(predict("content")).collect()
    print("[batch] sẵn sàng", flush=True)

    run_no, nxt = 0, time.time() + args.batch_every
    while True:
        if os.path.exists(final_f):
            run_no += 1
            try:
                batch_layer(run_no, final=True)
            except Exception as e:
                print("[batch] lần cuối lỗi:", e, flush=True)
            open(final_done, "w").close()
            break
        if time.time() >= nxt and os.path.isdir(master) and any(f.startswith("b") for f in os.listdir(master)):
            run_no += 1
            try:
                batch_layer(run_no)
            except Exception as e:
                print("[batch] lỗi:", e, flush=True)
            nxt = time.time() + args.batch_every
        time.sleep(0.5)
    spark.stop()


if __name__ == "__main__":
    main()
