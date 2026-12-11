"""Phân tích 1 lượt chạy so sánh Kappa / Lambda -> data/bench/arch/<run>/result.json

    python3 -m src.arch.analyze --run <tên>      (trong container spark-master)

- Độ trễ: từ lúc producer gửi tới lúc micro-batch chứa message đó đã commit vào Postgres, theo từng pha.
- CPU: số giây CPU của container spark-master (driver) + spark-worker (executor) trong mỗi pha.
- Sai số dashboard: mỗi 5 giây chụp con số dashboard đang hiển thị cho từng cửa sổ, so với số đúng
  (số review KHÁC NHAU trong cửa sổ, tính lại từ dữ liệu gốc). Chỉ xét cửa sổ đã đóng ít nhất 15 giây,
  để độ trễ bình thường của pipeline không bị tính là sai.
"""
import argparse
import glob
import json

import numpy as np
import pandas as pd
import psycopg2

PG = dict(host="postgres", dbname="tiki", user="tiki", password="tiki")
WIN = pd.Timedelta(seconds=10)
SETTLE = pd.Timedelta(seconds=15)


def pct(a):
    if not len(a):
        return None
    return {k: round(float(np.percentile(a, q)) / 1000, 2) for k, q in (("p50", 50), ("p95", 95), ("p99", 99), ("max", 100))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    run = ap.parse_args().run
    out = f"/data/bench/arch/{run}"
    arch, model = run.split("_")[:2]

    lat = pd.read_csv(f"{out}/lat.csv", names=["phase", "ms"])
    phases = pd.read_csv(f"{out}/phases.csv")
    raw = pd.concat(pd.read_parquet(f) for f in glob.glob(f"/data/lake/arch/{run}/master/b*.parquet"))
    raw["event_ts"] = pd.to_datetime(raw["event_ts"], utc=True)
    first = raw.sort_values("event_ts").drop_duplicates("review_id")
    first["w"] = first["event_ts"].dt.floor("10s")
    truth = first.groupby("w").agg(n_true=("review_id", "size"), phase=("phase", lambda s: s.mode()[0]))

    conn = psycopg2.connect(**PG)
    snap = pd.read_sql("SELECT snap_ts, window_start AS w, n FROM arch_snap WHERE run_id = %s", conn, params=(run,))
    br = pd.read_sql("SELECT run_no, duration_s, unique_rows, final FROM arch_batchruns WHERE run_id = %s ORDER BY run_no",
                     conn, params=(run,))
    snap["snap_ts"] = pd.to_datetime(snap["snap_ts"], utc=True)
    snap["w"] = pd.to_datetime(snap["w"], utc=True)
    s = snap.merge(truth, left_on="w", right_index=True, how="inner")
    s = s[s["w"] + WIN + SETTLE <= s["snap_ts"]]
    s["err"] = (s["n"] - s["n_true"]) / s["n_true"]
    last = snap[snap["snap_ts"] == snap["snap_ts"].max()].merge(truth, left_on="w", right_index=True)

    res = {"run": run, "arch": arch, "model": model,
           "sent": int(phases["sent"].sum()), "dups": int(phases["dups"].sum()),
           "unique_seen": int(len(first)), "raw_seen": int(len(raw)), "phases": {},
           "final_abs_err_pct": round(float(((last["n"] - last["n_true"]).abs() / last["n_true"]).mean() * 100), 2),
           "batch_runs": br.to_dict("records")}
    for p in phases.itertuples():
        e = s[s["phase"] == p.phase]["err"]
        res["phases"][p.phase] = {
            "rate": p.rate, "sent": int(p.sent), "dups": int(p.dups),
            "latency_s": pct(lat[lat["phase"] == p.phase]["ms"].to_numpy()),
            "cpu_cores": round((p.cpu_master_s + p.cpu_worker_s) / p.wall_s, 2),
            "cpu_master_s": p.cpu_master_s, "cpu_worker_s": p.cpu_worker_s, "wall_s": p.wall_s,
            "dashboard_err_pct": {"mean_abs": round(float(e.abs().mean() * 100), 2) if len(e) else None,
                                  "max": round(float(e.max() * 100), 2) if len(e) else None,
                                  "exact_share": round(float((e == 0).mean()), 3) if len(e) else None,
                                  "n_snapshots": int(len(e))}}
    rd = f"{out}/reader.csv"
    if glob.glob(rd) and "t0" in phases:                      # dashboard: thời gian mỗi lần truy vấn theo pha
        q = pd.read_csv(rd, names=["viewer", "t", "ms", "rows"])
        for p in phases.itertuples():
            x = q[(q["t"] >= p.t0) & (q["t"] < p.t1)]
            gaps = x.sort_values("t").groupby("viewer")["t"].diff().dropna()
            res["phases"][p.phase]["query_s"] = pct(x["ms"].to_numpy())
            res["phases"][p.phase]["query_rows_p50"] = int(x["rows"].median()) if len(x) else None
            res["phases"][p.phase]["refresh_gap_s_p50"] = round(float(gaps.median()), 2) if len(gaps) else None
            res["phases"][p.phase]["n_queries"] = int(len(x))
    json.dump(res, open(f"{out}/result.json", "w"), indent=2, default=str)
    print(json.dumps(res, indent=1, default=str))


if __name__ == "__main__":
    main()
