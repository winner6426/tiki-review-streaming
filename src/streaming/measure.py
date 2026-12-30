"""Measure one replay round without starting another Spark job or changing tables.

docker compose exec spark-master python3 -m src.streaming.measure --round 31 --wait-seconds 600
"""
import argparse
import json
import os
import time

import psycopg2

from src.common import config


SQL = """
WITH d AS (
 SELECT * FROM tiki_reviews WHERE review_id >= %(lo)s AND review_id < %(hi)s
   AND model_name = %(model)s
), bounds AS (
 SELECT date_bin(interval '10 seconds', min(ingest_ts), timestamp '1970-01-01') - interval '50 seconds' AS lo,
        date_bin(interval '10 seconds', max(ingest_ts), timestamp '1970-01-01') AS hi
 FROM d WHERE predicted_sentiment IS NOT NULL
), expected AS (
 SELECT ws AS window_start, count(*) AS n,
  count(*) FILTER (WHERE predicted_sentiment='positive') AS n_pos,
  count(*) FILTER (WHERE rating>=4) AS n_rating_pos,
  count(*) FILTER (WHERE is_mismatch) AS n_mismatch,
  avg(sentiment_score) AS avg_score, max(ingest_ts) AS last_ingest_ts
 FROM bounds CROSS JOIN LATERAL generate_series(lo,hi,interval '10 seconds') ws
 JOIN tiki_reviews d ON d.ingest_ts>=ws AND d.ingest_ts<ws+interval '1 minute'
           AND d.predicted_sentiment IS NOT NULL AND d.model_name = %(model)s
 GROUP BY ws
), actual AS (
 SELECT w.* FROM live_sentiment w CROSS JOIN bounds b
 WHERE window_start BETWEEN b.lo AND b.hi
), checked AS (
 SELECT count(*) AS windows,
 count(*) FILTER (WHERE e.n IS DISTINCT FROM a.n OR e.n_pos IS DISTINCT FROM a.n_pos
  OR e.n_rating_pos IS DISTINCT FROM a.n_rating_pos OR e.n_mismatch IS DISTINCT FROM a.n_mismatch
  OR e.last_ingest_ts IS DISTINCT FROM a.last_ingest_ts
  OR (e.avg_score IS NULL) IS DISTINCT FROM (a.avg_score IS NULL)
  OR abs(e.avg_score-a.avg_score)>0.000001) AS mismatches
 FROM expected e FULL OUTER JOIN actual a USING(window_start)
)
SELECT json_build_object(
 'reviews', (SELECT count(*) FROM d),
 'scored', (SELECT count(predicted_sentiment) FROM d),
 'positive', (SELECT count(*) FROM d WHERE predicted_sentiment='positive'),
 'negative', (SELECT count(*) FROM d WHERE predicted_sentiment='negative'),
 'mismatches', (SELECT count(*) FROM d WHERE is_mismatch),
 'latency_s', (SELECT json_build_object(
  'p50', percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at-ingest_ts)),
  'p95', percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at-ingest_ts)),
  'p99', percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at-ingest_ts)),
  'max', max(extract(epoch FROM updated_at-ingest_ts))) FROM d),
 'first_ingest_utc', (SELECT min(ingest_ts) FROM d),
 'last_ingest_utc', (SELECT max(ingest_ts) FROM d),
 'last_review_write_utc', (SELECT max(updated_at) FROM d),
 'review_completion_s', (SELECT extract(epoch FROM max(updated_at)-min(ingest_ts)) FROM d),
 'windows', (SELECT windows FROM checked),
 'window_mismatches', (SELECT mismatches FROM checked),
 'window_memberships', (SELECT coalesce(sum(n),0) FROM actual),
 'expected_memberships', (SELECT coalesce(sum(n),0) FROM expected),
 'round_memberships', (SELECT count(*)*6 FROM d WHERE predicted_sentiment IS NOT NULL),
 'last_window_write_utc', (SELECT max(updated_at) FROM actual),
 'q4_completion_s', (SELECT extract(epoch FROM max(updated_at)-(SELECT min(ingest_ts) FROM d)) FROM actual)
)
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--round", type=int, required=True, dest="round_id")
    parser.add_argument("--sent", type=int, default=3000)
    parser.add_argument("--wait-seconds", type=float, default=0)
    parser.add_argument("--out")
    args = parser.parse_args()
    if config.WINDOW != "1 minute" or config.WINDOW_SLIDE != "10 seconds":
        parser.error("Window verification currently requires WINDOW=1 minute / WINDOW_SLIDE=10 seconds")
    deadline = time.monotonic() + args.wait_seconds
    conn = psycopg2.connect(host=config.PG_HOST, port=config.PG_PORT, dbname=config.PG_DB,
                            user=config.PG_USER, password=config.PG_PASSWORD)
    conn.set_session(readonly=True, autocommit=True)
    try:
        while True:
            with conn.cursor() as cur:
                cur.execute(SQL, {"lo": args.round_id * 10**10, "hi": (args.round_id+1)*10**10,
                                  "model": config.MODEL_NAME})
                result = cur.fetchone()[0]
            complete = (result["reviews"] == args.sent and result["window_mismatches"] == 0
                        and result["window_memberships"] == result["expected_memberships"])
            if complete or time.monotonic() >= deadline:
                break
            print(f"Waiting: {result['reviews']}/{args.sent} reviews, "
                  f"{result['window_mismatches']} windows differ", flush=True)
            time.sleep(5)
    finally:
        conn.close()
    result.update(round_id=args.round_id, sent=args.sent, complete=complete,
                  model=config.MODEL_NAME, measurement="PostgreSQL updated_at - Kafka ingest_ts")
    payload = json.dumps(result, indent=2)
    if args.out:
        parent = os.path.dirname(args.out)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(payload + "\n")
    print(payload, flush=True)
    if not complete:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
