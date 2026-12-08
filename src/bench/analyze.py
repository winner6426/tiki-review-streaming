"""Tính latency từng review của một lần chạy: từ lúc producer gửi tới lúc kết quả cửa sổ chứa
review đó đã commit vào Postgres (Grafana đọc được).

    python3 -m src.bench.analyze --run-id r1

Cách ghép: mỗi micro-batch đọc một khoảng offset [start, end) trên từng partition (progress.jsonl).
Review ở (partition, offset) thuộc batch nào thì latency = commit của batch đó - lúc gửi.
Tách thêm 2 phần: chờ (gửi -> batch bắt đầu) và xử lý (batch bắt đầu -> commit).
"""
import argparse
import json
import os
from datetime import datetime

import numpy as np
import pandas as pd

RUNS = "/data/bench/runs"


def to_ms(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000


def stats(x):
    return {"p50": round(float(np.percentile(x, 50))), "p95": round(float(np.percentile(x, 95))),
            "p99": round(float(np.percentile(x, 99))), "max": round(float(np.max(x))),
            "mean": round(float(np.mean(x)))}


def analyze(run_id):
    d = f"{RUNS}/{run_id}"
    sent = pd.read_csv(f"{d}/produced.csv")
    commits = {r["batch_id"]: r["commit_ms"] for r in map(json.loads, open(f"{d}/sink.jsonl"))}

    ranges = []                                                # (partition, start, end, batch_id, start_ms)
    for line in open(f"{d}/progress.jsonl"):
        p = json.loads(line)
        if not p["numInputRows"]:
            continue
        src = p["sources"][0]
        load = lambda o: json.loads(o) if isinstance(o, str) else (o or {})
        start, end = load(src["startOffset"]), load(src["endOffset"])
        topic = next(iter(end))
        for part, e in end[topic].items():
            s = start.get(topic, {}).get(part, 0) if start else 0
            if e > s:
                ranges.append((int(part), s, e, p["batchId"], to_ms(p["timestamp"])))
    ranges = pd.DataFrame(ranges, columns=["partition", "start", "end", "batch_id", "batch_start_ms"])

    m = sent.merge(ranges, on="partition")
    m = m[(m.offset >= m.start) & (m.offset < m.end)].copy()
    m["commit_ms"] = m.batch_id.map(commits)
    m = m.dropna(subset=["commit_ms"])
    m["latency"] = m.commit_ms - m.sent_ms
    m["wait"] = m.batch_start_ms - m.sent_ms
    m["process"] = m.commit_ms - m.batch_start_ms

    meta = json.load(open(f"{d}/meta.json")) if os.path.exists(f"{d}/meta.json") else {}
    out = {"run_id": run_id, **meta, "phases": {}}
    for phase, g in sent.groupby("phase", sort=False):
        if phase == "warmup":
            continue
        got = m[m.phase == phase]
        batches = got.drop_duplicates("batch_id")
        out["phases"][phase] = {
            "sent": len(g),
            "processed": len(got),                             # < sent nghĩa là tới lúc dừng vẫn chưa xử lý kịp
            "latency_ms": stats(got.latency) if len(got) else None,
            "wait_ms": stats(got.wait) if len(got) else None,
            "process_ms": stats(got.process) if len(got) else None,
            "batches": len(batches),
            "rows_per_batch_p50": float(got.groupby("batch_id").size().median()) if len(got) else None,
        }
    with open(f"{d}/result.json", "w") as f:
        json.dump(out, f, indent=2, ensure_ascii=False)
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    print(json.dumps(analyze(ap.parse_args().run_id), indent=2, ensure_ascii=False))
