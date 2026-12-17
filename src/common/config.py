import os

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")    # địa chỉ Kafka
TOPIC_REVIEWS = os.getenv("TOPIC_REVIEWS", "tiki.reviews.raw")      # topic chứa review
TOPIC_PRODUCTS = os.getenv("TOPIC_PRODUCTS", "tiki.products.raw")   # topic chứa sản phẩm

# Data
SOURCE_RAW = os.getenv("SOURCE_RAW", "data/source/raw")             # JSON gốc 
SOURCE_REPLAY = os.getenv("SOURCE_REPLAY", "data/source/replay")    # Parquet location
HASH_SALT = os.getenv("HASH_SALT", "dev-salt-change-me")            # chuỗi hash

# Delta
LAKE = os.getenv("LAKE", "/data/lake")                  
BRONZE_REVIEWS = f"{LAKE}/bronze/reviews"               # message gốc từ Kafka
BRONZE_PRODUCTS = f"{LAKE}/bronze/products"
SILVER_REVIEWS = f"{LAKE}/silver/reviews"               # merge(sạch, k trùng)
SILVER_PRODUCTS = f"{LAKE}/silver/products"
QUARANTINE_REVIEWS = f"{LAKE}/quarantine/reviews"       # message lỗi
GOLD = f"{LAKE}/gold"                                   # bảng tổng hợp (src/batch/gold.py)
CHECKPOINTS = f"{LAKE}/_checkpoints"                    # Spark lưu offset

# Streaming
TRIGGER = os.getenv("TRIGGER", "10 seconds")                                      # mỗi micro-batch cách nhau bao lâu
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000"))    # số message tối đa mỗi batch

# Postgres
PG_HOST = os.getenv("PG_HOST", "postgres")     
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "tiki")            
PG_USER = os.getenv("PG_USER", "tiki")
PG_PASSWORD = os.getenv("PG_PASSWORD", "tiki")
PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"   

# Kafka trong docker
KAFKA_BOOTSTRAP_SPARK = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:19092") # gọi kafka = serivce kafka:19092

# Delta
SENTIMENT_REVIEWS = f"{LAKE}/sentiment/reviews"
GOLD_PRODUCT_DAILY = f"{GOLD}/product_daily"
GOLD_BRAND_MONTHLY = f"{GOLD}/brand_monthly"

MAX_FILES_PER_TRIGGER = int(os.getenv("MAX_FILES_PER_TRIGGER", "100"))
WINDOW = os.getenv("WINDOW", "1 minute")
WINDOW_SLIDE = os.getenv("WINDOW_SLIDE", "10 seconds")
WATERMARK = os.getenv("WATERMARK", "30 seconds")
# ---------- Model sentiment ----------
MODEL_DIR = os.getenv("MODEL_DIR", "/data/models")              # thư mục model trong container
SENTIMENT_MODEL = os.getenv("SENTIMENT_MODEL", f"{MODEL_DIR}/lr.joblib")  # file model đã train
MODEL_NAME = os.getenv("MODEL_NAME", "tfidf-lr-v1")             # tên ghi kèm mỗi dự đoán, để biết nhãn do model nào
MIN_CONTENT_LEN = 10        # nội dung ngắn hơn 10 ký tự thì không chấm (lúc train cũng bỏ các review này)
MISMATCH_LOW = 0.2          # 4–5 sao mà P(tích cực) <= 0,2  -> đánh dấu "lệch"
MISMATCH_HIGH = 0.8         # 1–2 sao mà P(tích cực) >= 0,8  -> đánh dấu "lệch"
