-- Chạy tự động lần đầu container Postgres khởi tạo (xem docs/PIPELINE.md mục 4.5)

CREATE TABLE IF NOT EXISTS tiki_reviews (
    review_id           BIGINT PRIMARY KEY,
    product_id          BIGINT NOT NULL,
    rating              SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    content             TEXT,
    has_content         BOOLEAN,
    created_at          TIMESTAMP NOT NULL,
    purchased_at        TIMESTAMP,
    customer_hash       TEXT,
    sentiment_by_rating TEXT,
    predicted_sentiment TEXT,
    sentiment_score     REAL,
    is_mismatch         BOOLEAN,
    model_name          TEXT,
    crawled_at          TIMESTAMP,
    ingest_ts           TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT now()
);
-- Bảng tạo từ bản init.sql cũ (thiếu 2 cột) thì CREATE ở trên bị bỏ qua -> thêm cột ở đây
ALTER TABLE tiki_reviews ADD COLUMN IF NOT EXISTS model_name TEXT;
ALTER TABLE tiki_reviews ADD COLUMN IF NOT EXISTS ingest_ts  TIMESTAMP;

CREATE INDEX IF NOT EXISTS idx_tr_product_created ON tiki_reviews (product_id, created_at);  -- "review của sản phẩm X theo thời gian"
CREATE INDEX IF NOT EXISTS idx_tr_ingest          ON tiki_reviews (ingest_ts);               -- "review N phút gần nhất"
CREATE INDEX IF NOT EXISTS idx_tr_mismatch        ON tiki_reviews (ingest_ts) WHERE is_mismatch;


CREATE TABLE IF NOT EXISTS tiki_products (
    product_id    BIGINT,
    name          TEXT,
    brand_name    TEXT,
    price         BIGINT,
    list_price    BIGINT,
    discount_rate INT,
    crawled_at    TIMESTAMP,
    PRIMARY KEY (product_id, crawled_at)
);

CREATE TABLE IF NOT EXISTS live_sentiment (
    window_start   TIMESTAMP PRIMARY KEY,  
    window_end     TIMESTAMP NOT NULL,
    n              INT,  -- số review có nội dung                   
    n_pos          INT,  -- số review model chấm tích cực 
    avg_score      REAL,                   
    n_rating_pos   INT,  -- số review 4 - 5 sao                  
    n_mismatch     INT,  --số review lệch     
    last_ingest_ts TIMESTAMP, --time review mới nhất vào kafka           
    updated_at     TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold_product_daily (
    product_id       BIGINT,
    d                DATE,                
    n_reviews        INT,
    avg_rating       REAL,
    neg_ratio_rating REAL,                 -- tỉ lệ 1–2 sao
    n_scored         INT,                  -- số review model đã chấm
    neg_ratio_model  REAL,                 -- tỉ lệ model chấm tiêu cực
    n_mismatch       INT,
    PRIMARY KEY (product_id, d)
);

CREATE TABLE IF NOT EXISTS gold_brand_monthly (
    brand_name       TEXT,
    month            TEXT, --yyyy-mm                
    n_reviews        INT,
    avg_rating       REAL,
    neg_ratio_rating REAL,
    neg_ratio_model  REAL,
    mismatch_ratio   REAL,
    PRIMARY KEY (brand_name, month)
);
