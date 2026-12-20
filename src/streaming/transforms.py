"""
Các phép biến đổi dataFrame
"""

from pyspark.sql import DataFrame 
from pyspark.sql import functions as F 
# F chứa các hàm làm việc trên cột 

from src.common import config 

# Schema của df mà spark đọc từ kafka
# Viết dưới dạng chuỗi ddl 

KAFKA_SCHEMA = ("key binary, value binary, topic string, partition int, offset long, "
                "timestamp timestamp, timestampType int") 

def parse(raw: DataFrame, ddl: str) -> DataFrame: 
    """
    """

    return (raw.select(F.col("value").cast("string").alias("json"),
                       F.col("timestamp").alias("ingest_ts"), # thời gian msg vào kafka 
                       "partition", "offset") # msg nằm ở đâu trong kafka 
            .withColumn("r", F.from_json("json", ddl))) # đọc chuỗi json thành STRUCT, nếu json lỗi gì các trường của r sẽ = NULL -> k làm chết job và sẽ được lọc ra 

def flag_valid_reviews(parsed: DataFrame) -> DataFrame: 
    """ 
    đánh dấu msg có bị hỏng không để đưa vào quarantine
    """

    ok = (F.col("r.review_id").isNotNull() & F.col("r.product_id").isNotNull()
          & F.col("r.created_at").isNotNull() & F.col("r.rating").between(1, 5)) 
    # không dùng and vì đây là biểu thức của spark, chưa phải true falsse 

    return parsed.withColumn("valid", F.coalesce(ok, F.lit(False)))
    # coalesce(a, b): a khác NULL thì lấy a, ngược lại lấy b -> mọi NULL thành False
    # F.lit(False): cột hằng số mang giá trị False

def clean_text(c): 
    """
    Bỏ tag HTML, gộp khoảng trắng. Không nên bỏ emoji(có thể dùng để train model)
    """

    c = F.regexp_replace(F.coalesce(c, F.lit("")), "<[^>]+>", " ") 
    # c mà NULL thì coi như chuỗi rỗng 
    # regexp_replace(cột, mẫu, thay_bằng): thay mọi chỗ khớp mẫu regex 

    return F.trim(F.regexp_replace(c, r"\s+", " "))
    # s: khoảng trắng, tab, xuống dòng

def clean_reviews(valid: DataFrame) -> DataFrame: 
    """
    input: các dòng valid của flag_valid_reviews
    output: schema của bảng silver
    """

    rating = F.col("rating") 
    return (valid.select("r.*", "ingest_ts", "partition", "offset")
            .withColumn("title", clean_text(F.col("title")))
            .withColumn("content", clean_text(F.col("content")))
            .withColumn("content_len", F.length("content"))
            .withColumn("has_content", F.col("content_len") >= config.MIN_CONTENT_LEN)
            .withColumn("created_at", F.timestamp_seconds("created_at"))
            .withColumn("purchased_at", F.timestamp_seconds("purchased_at"))
            .withColumn("crawled_at", F.timestamp_seconds("crawled_at"))
            .withColumn("review_month", F.date_format("created_at", "yyyy-MM"))
            .withColumn("sentiment_by_rating", F.when(rating >= 4, "positive").when(rating == 3, "neutral").otherwise("negative"))) # when giống if elif else 

def clean_products(parsed: DataFrame) -> DataFrame: 
    """ 
    DDổi các trường thời gian sang timestamp
    """

    return (parsed.filter(F.col("r.product_id").isNotNull())
            .select("r.*", "ingest_ts")
            .withColumn("crawled_at", F.timestamp_seconds("crawled_at")))
