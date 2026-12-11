"""Gộp kết quả các lượt so sánh Kappa / Lambda thành bảng markdown (lượt mới nhất của mỗi cặp kiến trúc + model).

    python -m src.arch.summary > data/bench/arch/RESULTS.md
"""
import glob
import json
import os

BASE = "data/bench/arch" if os.path.exists("data/bench/arch") else "/data/bench/arch"


def f(x, d=2):
    return "" if x is None else f"{x:.{d}f}".replace(".", ",")


def main():
    latest = {}
    for p in sorted(glob.glob(f"{BASE}/*/result.json")):
        r = json.load(open(p))
        if r["arch"] == "serving" or "_v" in r["run"]:          # lượt đo dashboard: bảng riêng
            continue
        latest[(r["model"], r["arch"])] = r
    print("## Độ trễ, CPU và sai số dashboard theo tốc độ\n")
    print("| Model | Kiến trúc | Tốc độ (review/s) | p50 (s) | p95 (s) | p99 (s) | CPU driver + producer (core) "
          "| CPU executor (core) | Sai số dashboard TB (%) | Sai số lớn nhất (%) | Cửa sổ đúng tuyệt đối |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for (m, a), r in sorted(latest.items()):
        for name, p in r["phases"].items():
            if name == "warmup":
                continue
            lat, e = p["latency_s"] or {}, p["dashboard_err_pct"]
            print(f"| {m} | {a} | {p['rate']} | {f(lat.get('p50'))} | {f(lat.get('p95'))} | {f(lat.get('p99'))} "
                  f"| {f(p['cpu_master_s'] / p['wall_s'])} | {f(p['cpu_worker_s'] / p['wall_s'])} "
                  f"| {f(e['mean_abs'])} | {f(e['max'])} | {f((e['exact_share'] or 0) * 100, 0)}% |")
    print("\n## Batch layer của Lambda (tính lại toàn bộ lịch sử mỗi 60 giây)\n")
    print("| Model | Kiến trúc | Lần chạy | Số review khác nhau đã tích lũy | Thời gian (s) |")
    print("|---|---|---|---|---|")
    for (m, a), r in sorted(latest.items()):
        if a.startswith("lambda"):
            for b in r["batch_runs"]:
                print(f"| {m} | {a} | {b['run_no']}{' (cuối)' if b['final'] else ''} | {b['unique_rows']:,} | {f(b['duration_s'], 1)} |")
    print("\n## Sau khi xử lý hết\n")
    print("| Model | Kiến trúc | Đã gửi | Bản trùng | Sai số dashboard cuối cùng (%) |")
    print("|---|---|---|---|---|")
    for (m, a), r in sorted(latest.items()):
        print(f"| {m} | {a} | {r['sent']:,} | {r['dups']:,} | {f(r['final_abs_err_pct'])} |")


if __name__ == "__main__":
    main()
