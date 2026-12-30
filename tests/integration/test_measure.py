"""Check global Q4 comparisons when replay rounds overlap in event time."""
import psycopg2

from src.common import config
from src.streaming.measure import SQL


def test_overlapping_rounds_include_previous_round_in_q4():
    conn = psycopg2.connect(host=config.PG_HOST, port=config.PG_PORT,
                            dbname=config.PG_DB, user=config.PG_USER,
                            password=config.PG_PASSWORD)
    try:
        with conn, conn.cursor() as cur:
            # Session-local shadows: no writes to the running pipeline's tables.
            cur.execute("CREATE TEMP TABLE tiki_reviews (LIKE public.tiki_reviews INCLUDING DEFAULTS)")
            cur.execute("ALTER TABLE tiki_reviews ALTER COLUMN created_at SET DEFAULT timestamp '2026-12-01'")
            cur.execute("CREATE TEMP TABLE live_sentiment (LIKE public.live_sentiment INCLUDING DEFAULTS)")
            cur.execute("""
                INSERT INTO tiki_reviews
                (review_id, product_id, rating, predicted_sentiment, sentiment_score,
                 is_mismatch, model_name, ingest_ts)
                VALUES (10000000001, 1, 1, 'negative', 0.1, false, 'test', '2026-12-30 12:00:10'),
                       (20000000001, 1, 5, 'positive', 0.9, false, 'test', '2026-12-30 12:00:20');
                INSERT INTO live_sentiment
                (window_start, window_end, n, n_pos, n_rating_pos, n_mismatch, avg_score, last_ingest_ts)
                SELECT ws, ws+interval '1 minute', count(*),
                       count(*) FILTER (WHERE predicted_sentiment='positive'),
                       count(*) FILTER (WHERE rating>=4), count(*) FILTER (WHERE is_mismatch),
                       avg(sentiment_score), max(ingest_ts)
                FROM generate_series(timestamp '2026-12-30 11:59:20',
                                     timestamp '2026-12-30 12:00:20', interval '10 seconds') ws
                JOIN tiki_reviews r ON r.ingest_ts>=ws AND r.ingest_ts<ws+interval '1 minute'
                GROUP BY ws
            """)
            cur.execute(SQL, dict(lo=2*10**10, hi=3*10**10, model="test"))
            result = cur.fetchone()[0]
            assert result["reviews"] == 1
            assert result["window_mismatches"] == 0
            assert result["window_memberships"] == result["expected_memberships"] == 11
            assert result["round_memberships"] == 6
    finally:
        conn.close()
