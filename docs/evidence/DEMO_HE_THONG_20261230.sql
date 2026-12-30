-- Chi doc so lieu cua luot demo replay_round = 29976265.
-- Chay bang psql -X -q -t -A -v ON_ERROR_STOP=1 de nhan mot dong JSON.
WITH demo AS (
    SELECT *, extract(epoch FROM updated_at - ingest_ts) AS latency_s
    FROM tiki_reviews
    WHERE review_id >= 299762650000000000
      AND review_id <  299762660000000000
      AND model_name = 'tfidf-lr-v1'
), review_stats AS (
    SELECT count(*) AS reviews,
           count(DISTINCT review_id) AS unique_review_ids,
           count(predicted_sentiment) AS scored,
           count(*) FILTER (WHERE predicted_sentiment IS NULL) AS unscored,
           count(*) FILTER (WHERE predicted_sentiment = 'positive') AS positive,
           count(*) FILTER (WHERE predicted_sentiment = 'negative') AS negative,
           count(*) FILTER (WHERE is_mismatch) AS mismatches,
           avg(rating) AS average_rating,
           avg(sentiment_score) AS average_positive_probability,
           count(*) FILTER (
               WHERE has_content IS DISTINCT FROM (predicted_sentiment IS NOT NULL)
           ) AS content_gate_violations,
           count(*) FILTER (
               WHERE predicted_sentiment IS NOT NULL
                 AND (sentiment_score IS NULL OR sentiment_score < 0 OR sentiment_score > 1)
           ) AS score_range_violations,
           min(ingest_ts) AS first_ingest_utc,
           max(ingest_ts) AS last_ingest_utc,
           min(updated_at) AS first_write_utc,
           max(updated_at) AS last_write_utc,
           percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_s) AS latency_p50_s,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s) AS latency_p95_s,
           percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_s) AS latency_p99_s,
           min(latency_s) AS latency_min_s,
           max(latency_s) AS latency_max_s,
           avg(latency_s) AS latency_mean_s,
           extract(epoch FROM max(updated_at) - min(ingest_ts)) AS ingest_to_last_write_s,
           extract(epoch FROM max(ingest_ts) - min(ingest_ts)) AS ingest_span_s
    FROM demo
), window_stats AS (
    -- live_sentiment khong co run_id: can doi chieu database_total_reviews
    -- va pham vi thoi gian truoc khi gan ket qua cho mot luot demo.
    SELECT count(*) AS windows,
           sum(n) AS memberships,
           sum(n_pos) AS positive_memberships,
           sum(n_mismatch) AS mismatch_memberships,
           min(window_start) AS first_window_utc,
           max(window_start) AS last_window_utc,
           max(updated_at) AS last_write_utc,
           max(last_ingest_ts) AS latest_ingest_utc,
           min(extract(epoch FROM updated_at - last_ingest_ts)) AS write_lag_min_s,
           max(extract(epoch FROM updated_at - last_ingest_ts)) AS write_lag_max_s,
           extract(epoch FROM max(updated_at) - (SELECT min(ingest_ts) FROM demo)) AS ingest_to_last_window_write_s
    FROM live_sentiment
), expected_windows AS (
    SELECT ws AS window_start,
           ws + interval '1 minute' AS window_end,
           count(d.review_id) AS n,
           count(*) FILTER (WHERE d.predicted_sentiment = 'positive') AS n_pos,
           count(*) FILTER (WHERE d.rating >= 4) AS n_rating_pos,
           count(*) FILTER (WHERE d.is_mismatch) AS n_mismatch,
           avg(d.sentiment_score) AS avg_score,
           max(d.ingest_ts) AS last_ingest_ts
    FROM (
        SELECT date_bin(interval '10 seconds', min(ingest_ts), timestamp '1970-01-01')
                   - interval '50 seconds' AS first_start,
               date_bin(interval '10 seconds', max(ingest_ts), timestamp '1970-01-01') AS last_start
        FROM demo WHERE predicted_sentiment IS NOT NULL
    ) bounds
    CROSS JOIN LATERAL generate_series(first_start, last_start, interval '10 seconds') ws
    LEFT JOIN demo d ON d.ingest_ts >= ws AND d.ingest_ts < ws + interval '1 minute'
                       AND d.predicted_sentiment IS NOT NULL
    GROUP BY ws HAVING count(d.review_id) > 0
), window_validation AS (
    SELECT count(*) AS compared_windows,
           count(*) FILTER (WHERE e.window_start IS NULL) AS unexpected_windows,
           count(*) FILTER (WHERE w.window_start IS NULL) AS missing_windows,
           count(*) FILTER (WHERE
               e.n IS DISTINCT FROM w.n OR e.n_pos IS DISTINCT FROM w.n_pos
               OR e.n_rating_pos IS DISTINCT FROM w.n_rating_pos
               OR e.n_mismatch IS DISTINCT FROM w.n_mismatch
               OR e.window_end IS DISTINCT FROM w.window_end
               OR e.last_ingest_ts IS DISTINCT FROM w.last_ingest_ts
               OR (e.avg_score IS NULL) IS DISTINCT FROM (w.avg_score IS NULL)
               OR abs(e.avg_score - w.avg_score) > 0.000001
           ) AS mismatching_windows
    FROM expected_windows e FULL OUTER JOIN live_sentiment w USING (window_start)
)
SELECT json_build_object(
    'replay_round', 29976265,
    'model_name', 'tfidf-lr-v1',
    'database_total_reviews', (SELECT count(*) FROM tiki_reviews),
    'products', (SELECT count(*) FROM tiki_products),
    'reviews', row_to_json(r),
    'q4', row_to_json(w),
    'q4_validation', row_to_json(v)
)
FROM review_stats r CROSS JOIN window_stats w CROSS JOIN window_validation v;
