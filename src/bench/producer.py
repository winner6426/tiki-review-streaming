"""Phát review vào Kafka với tốc độ cố định, ghi lại (partition, offset, lúc gửi) của từng message.

    docker compose exec spark-master python3 -m src.bench.producer --run-id r1 --rates 5,20 --seconds 90

Chạy trong container (không chạy trên Windows) để dùng chung đồng hồ với Spark khi tính latency.
Mỗi tốc độ là một pha; trước pha đầu có pha "warmup" không tính vào kết quả.
"""
import argparse
import csv
import json
import time

import pandas as pd
from kafka import KafkaProducer


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default="tiki.reviews.bench")
    ap.add_argument("--data", default="/data/bench/stream.parquet")
    ap.add_argument("--rates", default="5,20", help="msg/giây cho từng pha, cách nhau dấu phẩy")
    ap.add_argument("--seconds", type=int, default=90, help="độ dài mỗi pha")
    ap.add_argument("--warmup", type=int, default=20)
    ap.add_argument("--gap", type=int, default=15, help="nghỉ giữa các pha để hàng đợi rút hết")
    args = ap.parse_args()

    rows = pd.read_parquet(args.data, columns=["review_id", "product_id", "rating", "content"])
    rows = rows.to_dict("records")
    producer = KafkaProducer(bootstrap_servers="kafka:19092", acks=1, linger_ms=0,
                             key_serializer=lambda k: str(k).encode(),
                             value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode())
    log = []                                                   # (phase, partition, offset, sent_ms)

    phases = [("warmup", float(args.rates.split(",")[0]), args.warmup)]
    phases += [(f"rate_{r}", float(r), args.seconds) for r in args.rates.split(",")]
    i = 0
    for k, (phase, rate, seconds) in enumerate(phases):
        t0, n = time.time(), int(rate * seconds)
        for j in range(n):
            wait = t0 + j / rate - time.time()                # giữ đều nhịp, không gửi dồn
            if wait > 0:
                time.sleep(wait)
            r = rows[i % len(rows)]
            i += 1
            sent_ms = time.time() * 1000
            msg = {**r, "sent_ms": int(sent_ms), "phase": phase}
            producer.send(args.topic, key=r["product_id"], value=msg, timestamp_ms=int(sent_ms)) \
                .add_callback(lambda md, ph=phase, s=sent_ms: log.append((ph, md.partition, md.offset, s)))
        producer.flush()
        print(f"[producer] {phase}: {n} msg trong {time.time() - t0:.1f}s", flush=True)
        if k < len(phases) - 1:
            time.sleep(args.gap)

    with open(f"/data/bench/runs/{args.run_id}/produced.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["phase", "partition", "offset", "sent_ms"])
        w.writerows(log)
    open(f"/data/bench/runs/{args.run_id}/produced_done", "w").close()


if __name__ == "__main__":
    main()
