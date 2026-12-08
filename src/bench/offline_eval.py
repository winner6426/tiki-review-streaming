"""Đo nhanh offline tốc độ model trên 1 core (để chọn tốc độ phát khi test streaming),
kèm mức khớp với nhãn suy từ số sao để tham khảo.

    docker compose exec spark-worker python3 -m src.bench.offline_eval [--models phobert,visobert]

Tốc độ đo trên 1 luồng (MODEL_THREADS=1), đúng như mỗi task Spark chạy trên 1 core.
Kết quả ghi vào data/bench/offline_results.json.
"""
import argparse
import json
import os
import time

import numpy as np
import pandas as pd
from sklearn.metrics import accuracy_score, f1_score

from src.bench import models

DATA = os.getenv("BENCH_DATA", "/data/bench")


def rss_mb():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmRSS"):
                return int(line.split()[1]) / 1024


def bench(name, test, chunk):
    rss0 = rss_mb()
    m = models.get(name)
    rss_model = rss_mb() - rss0
    texts = test["content"].tolist()
    m.predict(texts[:chunk])                                   # chạy nóng (warm-up), không tính

    pred, score, chunk_s = [], [], []
    t0 = time.perf_counter()
    for i in range(0, len(texts), chunk):                      # giống pandas_udf: mỗi lần một lô
        t = time.perf_counter()
        p, s = m.predict(texts[i:i + chunk])
        chunk_s.append(time.perf_counter() - t)
        pred.append(p), score.append(s)
    total = time.perf_counter() - t0
    pred, y = np.concatenate(pred), test["is_positive"].to_numpy()

    per_text_ms = np.array(chunk_s) / chunk * 1000
    return {
        "model": name,
        "macro_f1": round(f1_score(y, pred, average="macro"), 4),
        "f1_neg": round(f1_score(~y, ~pred), 4),               # bắt được review không tích cực tốt tới đâu
        "accuracy": round(accuracy_score(y, pred), 4),
        "pred_pos_rate": round(float(pred.mean()), 4),
        "texts_per_s": round(len(texts) / total, 1),
        "ms_per_text_p50": round(float(np.percentile(per_text_ms, 50)), 2),
        "ms_per_text_p99": round(float(np.percentile(per_text_ms, 99)), 2),
        "load_s": round(m.load_s, 1),
        "rss_mb": round(rss_model, 0),
        "n": len(texts),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--models", default=",".join(list(models.ML) + list(models.MODELS)))
    ap.add_argument("--n", type=int, default=1000)
    ap.add_argument("--chunk", type=int, default=64)
    args = ap.parse_args()

    test = pd.read_parquet(f"{DATA}/test.parquet").head(args.n)
    out_path = f"{DATA}/offline_results.json"
    results = json.load(open(out_path)) if os.path.exists(out_path) else {}
    for name in args.models.split(","):
        r = bench(name, test, args.chunk)
        results[name] = r
        print(json.dumps(r, ensure_ascii=False), flush=True)
        json.dump(results, open(out_path, "w"), indent=2, ensure_ascii=False)
        models._cache.clear()


if __name__ == "__main__":
    main()
