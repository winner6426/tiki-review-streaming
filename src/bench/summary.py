"""Gộp kết quả offline + streaming của mọi lần chạy thành bảng markdown.

    python -m src.bench.summary            (chạy trên máy hoặc trong container đều được)
"""
import glob
import json
import os

BENCH = os.getenv("BENCH_DATA", "data/bench" if os.path.exists("data/bench") else "/data/bench")


def s(ms):
    return f"{ms / 1000:.1f}".replace(".", ",")


def main():
    off = json.load(open(f"{BENCH}/offline_results.json"))
    print("| Model | macro-F1 | F1 lớp không tích cực | review/s (1 core) | ms/review |")
    print("|---|---|---|---|---|")
    for m, r in off.items():
        print(f"| {m} | {r['macro_f1']:.3f} | {r['f1_neg']:.3f} | {r['texts_per_s']} | {r['ms_per_text_p50']} |")

    latest = {}                                                # lần chạy mới nhất của mỗi model
    for path in sorted(glob.glob(f"{BENCH}/runs/*/result.json")):
        r = json.load(open(path))
        if r.get("phase_s", 0) >= 60:
            latest[r["model"]] = r
    print("\n| Model | Tốc độ gửi (review/s) | Xử lý | p50 (s) | p95 (s) | p99 (s) | max (s) | review/batch |")
    print("|---|---|---|---|---|---|---|---|")
    for m, r in latest.items():
        for phase, p in r["phases"].items():
            lat = p["latency_ms"]
            if not lat:
                print(f"| {m} | {phase[5:]} | {p['processed']}/{p['sent']} | | | | | |")
                continue
            print(f"| {m} | {phase[5:]} | {p['processed']}/{p['sent']} | {s(lat['p50'])} | {s(lat['p95'])} | "
                  f"{s(lat['p99'])} | {s(lat['max'])} | {p['rows_per_batch_p50']:.0f} |")


if __name__ == "__main__":
    main()
