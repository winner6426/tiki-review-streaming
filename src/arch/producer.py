"""Phát review vào Kafka ở một tốc độ cố định, có gửi trùng một phần để giả lập producer retry.

    python3 -m src.arch.producer --rate 300 --seconds 60 --phase r300 --start 0 --dup 0.05

Chạy trong container spark-master (cùng đồng hồ với Spark). In ra JSON: số đã gửi, số bản trùng,
chỉ số bắt đầu cho lần chạy sau (để review_id không lặp giữa các pha).
"""
import argparse
import heapq
import json
import random
import time

import pandas as pd
from kafka import KafkaProducer

TOPIC = "tiki.reviews.arch"          # giống src/arch/job.py (không import job vì job cần pyspark)

ROUND = 10**10


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, required=True)
    ap.add_argument("--seconds", type=float, required=True)
    ap.add_argument("--phase", required=True)
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--dup", type=float, default=0.05, help="tỉ lệ message bị gửi lại")
    ap.add_argument("--dup-delay", type=float, default=3.0, help="bản trùng tới sau tối đa bao nhiêu giây")
    args = ap.parse_args()

    rows = pd.read_parquet("/data/bench/stream.parquet", columns=["review_id", "rating", "content"]).to_dict("records")
    kafka = KafkaProducer(bootstrap_servers="kafka:19092", linger_ms=5,
                          value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))
    rnd = random.Random(args.start)
    pending = []                                   # (thời điểm gửi lại, msg)
    i, sent, dups = args.start, 0, 0
    t0 = time.perf_counter()
    end = t0 + args.seconds

    def send(msg):
        msg = dict(msg, sent_ms=int(time.time() * 1000))
        kafka.send(TOPIC, value=msg)

    while True:
        now = time.perf_counter()
        while pending and pending[0][0] <= now:
            send(heapq.heappop(pending)[2])
            dups += 1
        if now >= end:
            if not pending:
                break
        else:
            due = int((now - t0) * args.rate) - (i - args.start)
            for _ in range(max(0, due)):
                r = rows[i % len(rows)]
                msg = {"review_id": (i // len(rows)) * ROUND + int(r["review_id"]), "rating": int(r["rating"]),
                       "content": r["content"], "phase": args.phase}
                send(msg)
                sent += 1
                if rnd.random() < args.dup:
                    heapq.heappush(pending, (now + rnd.uniform(0.2, args.dup_delay), i, msg))
                i += 1
        time.sleep(0.005)
    kafka.flush()
    print(json.dumps({"phase": args.phase, "sent": sent, "dups": dups, "next": i,
                      "rate": round(sent / args.seconds, 1)}))


if __name__ == "__main__":
    main()
