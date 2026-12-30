"""Web UI của bản demo: điều khiển producer + job Spark, hiển thị kết quả streaming theo thời gian thực.

    docker compose exec -d spark-master python3 -m src.demo.app
    -> mở http://localhost:8501

Chạy trong container spark-master vì ở đó có sẵn spark-submit, kafka-python, psycopg2 và pandas.
Chỉ dùng thư viện chuẩn cho web server (http.server), không cần cài thêm gì.
"""
import json
import os
import random
import subprocess
import threading
import time
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pandas as pd
import psycopg2
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import (KafkaConnectionError, KafkaTimeoutError,
                          NoBrokersAvailable, TopicAlreadyExistsError)

from src.demo.common import PG, READY, STOP, TOPIC

BENCH = "/data/bench"
HERE = os.path.dirname(__file__)
JOB_LOG = "/tmp/demo_job.log"
PORT = 8501
CONTROL_LOCK = threading.RLock()


def ensure_topic(wait_seconds=60):
    """Allow a newly started broker to become ready before opening the UI."""
    deadline = time.monotonic() + wait_seconds
    while True:
        admin = None
        try:
            admin = KafkaAdminClient(bootstrap_servers="kafka:19092",
                                     api_version_auto_timeout_ms=2000,
                                     request_timeout_ms=5000)
            admin.create_topics([NewTopic(TOPIC, num_partitions=6, replication_factor=1,
                                          topic_configs={"retention.ms": str(3600 * 1000)})])
            return
        except TopicAlreadyExistsError:
            return
        except (NoBrokersAvailable, KafkaConnectionError, KafkaTimeoutError) as exc:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    "Cannot connect to Kafka at kafka:19092. "
                    "Check: docker compose ps kafka; docker compose logs --tail 50 kafka"
                ) from exc
            print("[demo] Waiting for Kafka at kafka:19092; retrying...", flush=True)
        finally:
            if admin is not None:
                admin.close()
        time.sleep(min(2, remaining))


class Producer(threading.Thread):
    """Phát review từ data/bench/stream.parquet (30.000 review thật có nội dung, chưa dùng để train)
    vào Kafka với tốc độ chỉnh được. Chế độ 'đợt chê': trong N giây, 70% review gửi đi là review 1–2 sao."""

    def __init__(self):
        super().__init__(daemon=True)
        df = pd.read_parquet(f"{BENCH}/stream.parquet")
        self.rows = df[["review_id", "product_id", "rating", "content"]].to_dict("records")
        self.neg = [r for r in self.rows if r["rating"] <= 2]
        self.rate = 100.0
        self.running = False
        self.burst_until = 0.0
        self.sent = 0
        self.session_start_sent = 0
        self.history = []                  # (thời điểm, số đã gửi) để tính tốc độ thật
        self.kafka = None

    def run(self):
        i, t_next = 0, time.perf_counter()
        while True:
            if not self.running:
                time.sleep(0.1)
                t_next = time.perf_counter()
                continue
            if self.kafka is None:
                self.kafka = KafkaProducer(
                    bootstrap_servers="kafka:19092", linger_ms=5,
                    key_serializer=lambda k: str(k).encode(),
                    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))
            now = time.perf_counter()
            while t_next <= now and self.running:        # gửi đủ số message đến hạn
                burst = time.time() < self.burst_until and random.random() < 0.7
                row = random.choice(self.neg) if burst else self.rows[i % len(self.rows)]
                i += 1
                self.sent += 1
                self.kafka.send(TOPIC, key=row["product_id"], value={
                    "msg_id": self.sent, "review_id": int(row["review_id"]), "product_id": int(row["product_id"]),
                    "rating": int(row["rating"]), "content": row["content"], "sent_ms": int(time.time() * 1000)})
                t_next += 1.0 / self.rate
            if now - t_next > 2:                         # tụt lại quá xa (vd. vừa đổi tốc độ) thì không dồn bù
                t_next = now
            self.record()
            time.sleep(0.005)

    def record(self):
        now = time.time()
        if not self.history or now - self.history[-1][0] >= 0.5:
            self.history = [h for h in self.history if now - h[0] <= 5] + [(now, self.sent)]

    def actual_rate(self):
        if not self.running or len(self.history) < 2:
            return 0.0
        (t0, s0), (t1, s1) = self.history[0], self.history[-1]
        return (s1 - s0) / (t1 - t0)


class Job:
    """Khởi động / dừng job Spark (spark-submit chạy trong cùng container)."""

    def __init__(self):
        self.proc = None
        self.started = None
        self.stopping = False
        self.generation = 0

    def start(self):
        if self.alive():
            return
        for f in (READY, STOP):
            if os.path.exists(f):
                os.remove(f)
        self.started = time.time()
        with open(JOB_LOG, "w") as output:
            self.proc = subprocess.Popen(["/opt/spark/bin/spark-submit", "src/demo/stream_job.py"],
                                         cwd="/opt/app", stdout=output, stderr=subprocess.STDOUT)

    def stop(self):
        with CONTROL_LOCK:
            proc = self.proc
        try:
            if proc is not None and proc.poll() is None:
                open(STOP, "w").close()
                try:
                    proc.wait(timeout=40)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        finally:
            with CONTROL_LOCK:
                self.stopping = False

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def state(self):
        if self.stopping:
            return "stopping"
        if not self.alive():
            return "stopped"
        return "running" if os.path.exists(READY) else "starting"


producer, job = Producer(), Job()
try:                                     # tên sản phẩm cho danh sách review (không có thì chỉ hiện product_id)
    names = pd.read_parquet(f"{BENCH}/demo_products.parquet").set_index("product_id")["name"].to_dict()
except FileNotFoundError:
    names = {}


def autostart_producer(generation, proc):
    """Only the current start request may enable the producer after readiness."""
    while True:
        with CONTROL_LOCK:
            if generation != job.generation or proc is not job.proc or job.stopping:
                return
            state = job.state()
            if state == "running":
                producer.running = True
                return
            if state != "starting":
                return
        time.sleep(0.5)


def start_demo():
    with CONTROL_LOCK:
        if job.stopping:
            return False
        if not job.alive():
            producer.running = False
            producer.session_start_sent = producer.sent
            producer.history = []
            producer.burst_until = 0
        job.start()
        job.generation += 1
        threading.Thread(target=autostart_producer,
                         args=(job.generation, job.proc), daemon=True).start()
        return True


def stop_demo():
    with CONTROL_LOCK:
        job.generation += 1  # Cancel pending callbacks before stopping Spark.
        producer.running = False
        if job.stopping:
            return
        job.stopping = True
        threading.Thread(target=job.stop, daemon=True).start()


def q(cur, sql, *args):
    cur.execute(sql, args)
    return cur.fetchall()


def snapshot():
    with CONTROL_LOCK:
        out = {"producer": {"running": producer.running, "rate": producer.rate,
                        "sent": producer.sent - producer.session_start_sent,
                        "actual_rate": round(producer.actual_rate(), 1),
                        "burst_left": max(0, round(producer.burst_until - time.time()))},
           "job": {"state": job.state(),
                   "uptime": round(time.time() - job.started) if job.alive() and job.started else 0}}
    try:
        conn = psycopg2.connect(connect_timeout=2, **PG)
    except psycopg2.Error as e:
        out["error"] = f"Không kết nối được Postgres: {e}"
        return out
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT to_regclass('demo_batches') IS NOT NULL")
            if not cur.fetchone()[0]:
                return out
            (total, batches, last_commit_age), = q(cur, """
                SELECT coalesce(sum(n), 0), count(*),
                       EXTRACT(EPOCH FROM clock_timestamp() - max(committed)) FROM demo_batches""")
            (n30, p50, p95, p99, pos30, thr, agree30, tp, fn, fp, tn), = q(cur, """
                SELECT count(*),
                       percentile_cont(0.5)  WITHIN GROUP (ORDER BY lat),
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY lat),
                       percentile_cont(0.99) WITHIN GROUP (ORDER BY lat),
                       avg(is_positive::int),
                       count(*) / 30.0,
                       avg((is_positive = (rating >= 4))::int),          -- accuracy so với số sao, đo realtime
                       count(*) FILTER (WHERE rating >= 4 AND is_positive),
                       count(*) FILTER (WHERE rating >= 4 AND NOT is_positive),
                       count(*) FILTER (WHERE rating < 4 AND is_positive),
                       count(*) FILTER (WHERE rating < 4 AND NOT is_positive)
                FROM (SELECT EXTRACT(EPOCH FROM stored_at - sent_at) AS lat, is_positive, rating, stored_at
                      FROM demo_reviews WHERE stored_at > clock_timestamp() - interval '30 seconds') x""")
            out["kpi"] = {"total": int(total), "batches": batches, "last_commit_age": last_commit_age,
                          "n30": n30, "p50": p50, "p95": p95, "p99": p99, "pos30": pos30,
                          "throughput": float(thr or 0), "agree30": agree30,
                          "live_confusion": {"tp": tp, "fn": fn, "fp": fp, "tn": tn}}
            out["windows"] = [
                {"t": w.timestamp() * 1000, "n": n, "pos": n_pos / n, "rating_pos": n_rp / n,
                 "mismatch": n_mm, "avg_score": s / n, "age": age}
                for w, n, n_pos, n_rp, n_mm, s, age in q(cur, """
                    SELECT window_start, n, n_pos, n_rating_pos, n_mismatch, sum_score,
                           EXTRACT(EPOCH FROM clock_timestamp() - window_start)
                    FROM demo_window WHERE window_start > clock_timestamp() - interval '5 minutes'
                    ORDER BY window_start""")]
            out["latency"] = [
                {"t": t.timestamp() * 1000, "p50": a, "p95": b, "n": n}
                for t, a, b, n in q(cur, """
                    SELECT date_trunc('second', stored_at) AS t,
                           percentile_cont(0.5)  WITHIN GROUP (ORDER BY lat),
                           percentile_cont(0.95) WITHIN GROUP (ORDER BY lat), count(*)
                    FROM (SELECT stored_at, EXTRACT(EPOCH FROM stored_at - sent_at) AS lat FROM demo_reviews
                          WHERE stored_at > clock_timestamp() - interval '3 minutes') x
                    GROUP BY 1 ORDER BY 1""")]
            out["batches"] = [
                {"id": b, "n": n, "score_s": sc, "write_s": wr}
                for b, n, sc, wr in q(cur, """
                    SELECT batch_id, n, EXTRACT(EPOCH FROM scored - started), EXTRACT(EPOCH FROM committed - scored)
                    FROM demo_batches ORDER BY batch_id DESC LIMIT 8""")]
            cols = ("rating", "content", "is_positive", "score", "is_mismatch", "product_id", "lat")
            sql = """SELECT rating, left(content, 220), is_positive, score, is_mismatch, product_id,
                            EXTRACT(EPOCH FROM stored_at - sent_at)
                     FROM demo_reviews {} ORDER BY msg_id DESC LIMIT {}"""
            out["feed"] = [dict(zip(cols, r)) for r in q(cur, sql.format("", 14))]
            out["mismatch"] = [dict(zip(cols, r)) for r in q(cur, sql.format("WHERE is_mismatch", 6))]
            for r in out["feed"] + out["mismatch"]:
                r["product"] = names.get(r["product_id"], "")
    finally:
        conn.close()
    return out


METRIC_ROWS = [                          # (tên hiển thị, khóa trong clean_results.json, đang dùng trong demo?)
    ("Số sao (4–5 = tích cực)", None, False),
    ("NB", "nb/base", False),
    ("SVM", "svm/base", False),
    ("LR", "lr/base", True),
    ("NB + làm sạch nhãn", "nb/flip_pos", False),
    ("SVM + làm sạch nhãn", "svm/flip_pos", False),
    ("LR + làm sạch nhãn", "lr/flip_pos", False),
]


def model_metrics():
    """Chỉ số offline (src/bench/clean_labels.py): trên 290 review gán tay và 4.000 review theo số sao."""
    path = f"{BENCH}/eval/clean_results.json"
    if not os.path.exists(path):
        return {"rows": []}
    d = json.load(open(path))
    rows = []
    for name, key, active in METRIC_ROWS:
        if key is None:
            rows.append({"name": name, "active": False, "human": d["stars_vs_human"], "stars": None})
        elif key in d["results"]:
            r = d["results"][key]
            rows.append({"name": name, "active": active, "human": r["human"], "stars": r["stars"]})
    return {"rows": rows}


def to_json(o):
    return float(o) if isinstance(o, Decimal) else str(o)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):                    # không in log mỗi request
        pass

    def send(self, code, body, ctype="application/json; charset=utf-8"):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False, default=to_json).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            self.send(200, open(os.path.join(HERE, "index.html"), "rb").read(), "text/html; charset=utf-8")
        elif self.path == "/api/snapshot":
            self.send(200, snapshot())
        elif self.path == "/api/metrics":
            self.send(200, model_metrics())
        elif self.path == "/api/joblog":
            text = open(JOB_LOG, encoding="utf-8", errors="replace").read()[-6000:] if os.path.exists(JOB_LOG) else ""
            self.send(200, {"log": text})
        else:
            self.send(404, {"error": "not found"})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        action = self.path.rsplit("/", 1)[-1]
        if action == "start":
            if body.get("rate"):
                producer.rate = max(1.0, min(2000.0, float(body["rate"])))
            if not start_demo():
                return self.send(409, {"error": "Spark đang dừng. Đợi dừng xong rồi bắt đầu phiên mới."})
        elif action == "stop":
            stop_demo()
        elif action == "rate":
            producer.rate = max(1.0, min(2000.0, float(body["rate"])))
        elif action == "pause":
            with CONTROL_LOCK:
                job.generation += 1
                producer.running = not producer.running and job.state() == "running"
        elif action == "burst":
            producer.burst_until = time.time() + float(body.get("seconds", 20))
        else:
            return self.send(404, {"error": "unknown action"})
        self.send(200, {"ok": True})


def main():
    ensure_topic()
    producer.start()
    print(f"[demo] UI: http://localhost:{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
