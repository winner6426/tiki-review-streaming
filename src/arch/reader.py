"""Giả lập dashboard: N người xem, mỗi người refresh 5 giây một lần, xem 5 phút gần nhất theo cửa sổ 10 giây.

    python3 -m src.arch.reader --run <tên> --mode stream|serving --viewers 3

stream  : model đã chạy ở speed layer -> chỉ đọc bảng cửa sổ arch_rt đã tính sẵn
serving : model chạy ở serving layer -> mỗi lần refresh lấy review thô 5 phút gần nhất (arch_raw),
          chạy model LR ngay lúc đó rồi gom theo cửa sổ

Ghi /data/bench/arch/<run>/reader.csv: viewer, lúc bắt đầu truy vấn, thời gian truy vấn (ms), số dòng.
Dừng khi có file /tmp/arch_reader_stop.
"""
import argparse
import os
import threading
import time

import pandas as pd
import psycopg2

PG = dict(host="postgres", dbname="tiki", user="tiki", password="tiki")
STOP = "/tmp/arch_reader_stop"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--mode", choices=["stream", "serving"], required=True)
    ap.add_argument("--viewers", type=int, default=1)
    ap.add_argument("--model", default="lr")
    ap.add_argument("--refresh", type=float, default=5.0)
    ap.add_argument("--minutes", type=int, default=5)
    args = ap.parse_args()
    out = open(f"/data/bench/arch/{args.run}/reader.csv", "a")
    lock = threading.Lock()
    model = None
    if args.mode == "serving":
        from src.bench import models
        model = models.get(args.model)                  # server nạp model 1 lần lúc khởi động

    def viewer(v):
        conn = psycopg2.connect(**PG)
        conn.autocommit = True
        cur = conn.cursor()
        while not os.path.exists(STOP):
            t0 = time.time()
            if args.mode == "stream":
                cur.execute("""SELECT window_start, n, n_pos FROM arch_rt
                               WHERE run_id = %s AND window_start > now() - %s * interval '1 minute'
                               ORDER BY window_start""", (args.run, args.minutes))
                rows = len(cur.fetchall())
            else:
                cur.execute("""SELECT review_id, content, event_ts FROM arch_raw
                               WHERE run_id = %s AND event_ts > now() - %s * interval '1 minute'""",
                            (args.run, args.minutes))
                df = pd.DataFrame(cur.fetchall(), columns=["review_id", "content", "event_ts"])
                rows = len(df)
                if rows:
                    df["pos"] = model.predict(df["content"].tolist())[0]
                    df["w"] = pd.to_datetime(df["event_ts"], utc=True).dt.floor("10s")
                    df.groupby("w").agg(n=("review_id", "size"), n_pos=("pos", "sum"))
            dt = time.time() - t0
            with lock:
                out.write(f"{v},{t0:.3f},{dt * 1000:.0f},{rows}\n")
                out.flush()
            time.sleep(max(0.0, args.refresh - dt))      # truy vấn chậm hơn chu kỳ thì refresh bị trễ theo

    ts = [threading.Thread(target=viewer, args=(v,), daemon=True) for v in range(args.viewers)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()


if __name__ == "__main__":
    main()
