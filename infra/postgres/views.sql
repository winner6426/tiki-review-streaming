-- View cho Grafana. Chạy lại nhiều lần không lỗi (CREATE OR REPLACE):
--   docker compose exec -T postgres psql -U tiki -d tiki < infra/postgres/views.sql

-- Cửa sổ realtime: tỉ lệ + cờ cửa sổ ít review + độ trễ
CREATE OR REPLACE VIEW v_sentiment_live AS
SELECT window_start, window_end, n, n_mismatch, avg_score,
       n_pos::float        / NULLIF(n, 0) AS pos_ratio_model,
       n_rating_pos::float / NULLIF(n, 0) AS pos_ratio_rating,
       n < 30                             AS low_n,                 -- ít hơn 30 review: sai số khoảng ±14 điểm %
       EXTRACT(EPOCH FROM updated_at - last_ingest_ts) AS lag_s
FROM live_sentiment;

-- Review mà model rất chắc ngược với số sao
CREATE OR REPLACE VIEW v_mismatch_recent AS
SELECT review_id, product_id, rating, sentiment_score, left(content, 200) AS content, ingest_ts
FROM tiki_reviews
WHERE is_mismatch
ORDER BY ingest_ts DESC
LIMIT 200;

-- Sản phẩm bị chê nhiều trong 24 giờ qua (theo model)
CREATE OR REPLACE VIEW v_product_negative_24h AS
SELECT r.product_id, p.name, count(*) AS n_scored,
       avg((r.predicted_sentiment = 'negative')::int) AS neg_ratio_model,
       avg((r.rating <= 2)::int)                     AS neg_ratio_rating
FROM tiki_reviews r
LEFT JOIN LATERAL (SELECT name FROM tiki_products p
                   WHERE p.product_id = r.product_id ORDER BY crawled_at DESC LIMIT 1) p ON true
WHERE r.predicted_sentiment IS NOT NULL AND r.ingest_ts > now() - interval '24 hours'
GROUP BY r.product_id, p.name
HAVING count(*) >= 5;

-- Sức khỏe pipeline
CREATE OR REPLACE VIEW v_pipeline_health AS
SELECT (SELECT max(updated_at) FROM live_sentiment)                               AS last_window_update,
       (SELECT max(ingest_ts) FROM tiki_reviews)                                   AS last_review_ingest,
       (SELECT count(*) FROM tiki_reviews)                                         AS n_reviews,
       (SELECT count(*) FROM tiki_reviews WHERE predicted_sentiment IS NOT NULL)   AS n_scored;
