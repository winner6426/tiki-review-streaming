"""
Q3: silver (readStream) -> model LR (pandas_udf) -> Delta sentiment/reviews + Postgres tiki_reviews
"""
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, StringType, StructField, StructType

from src.common import config
from src.streaming import pg

SENTIMENT_DDL = ("review_id BIGINT, product_id BIGINT, rating INT, predicted_sentiment STRING, "
                 "sentiment_score FLOAT, is_mismatch BOOLEAN, model_name STRING, "
                 "ingest_ts TIMESTAMP, predicted_at TIMESTAMP")
DELTA_COLS = [c.split()[0] for c in SENTIMENT_DDL.split(", ")]
PG_COLS = ["review_id", "product_id", "rating", "content", "has_content", "created_at", "purchased_at",
           "customer_hash", "sentiment_by_rating", "predicted_sentiment", "sentiment_score",
           "is_mismatch", "model_name", "crawled_at", "ingest_ts"]


# Kiểu trả về viết bằng StructType, KHÔNG viết chuỗi "label string, score float":
# chuỗi DDL cần SparkSession có sẵn mới parse được, mà file này được import trước khi tạo SparkSession
PREDICT_TYPE = StructType([StructField("label", StringType()), StructField("score", FloatType())])


@F.pandas_udf(PREDICT_TYPE)
def _predict(content: pd.Series) -> pd.DataFrame:
    from src.sentiment import model          # import trên executor
    return model.predict(content)


# asNondeterministic: không cho Spark gọi UDF 2 lần khi lấy p.label và p.score
predict_udf = _predict.asNondeterministic()


def ensure_table(spark):
    """
    Tạo bảng sentiment/reviews rỗng trước, để Q4 readStream không lỗi vì bảng chưa có
    """
    if not DeltaTable.isDeltaTable(spark, config.SENTIMENT_REVIEWS):
        spark.createDataFrame([], SENTIMENT_DDL).write.format("delta").save(config.SENTIMENT_REVIEWS)


def score(silver):
    s = F.col("sentiment_score")
    mismatch = (((F.col("rating") >= 4) & (s <= config.MISMATCH_LOW))
                | ((F.col("rating") <= 2) & (s >= config.MISMATCH_HIGH)))
    return (silver.withColumn("p", predict_udf("content"))
            .withColumn("predicted_sentiment", F.col("p.label"))
            .withColumn("sentiment_score", F.col("p.score"))
            .drop("p")
            .withColumn("is_mismatch", F.when(F.col("predicted_sentiment").isNotNull(), mismatch))
            .withColumn("model_name", F.lit(config.MODEL_NAME))
            .withColumn("predicted_at", F.current_timestamp()))


def write_batch(df, batch_id):
    df.persist()      # model chỉ chạy 1 lần, dùng chung cho 2 lần ghi bên dưới
    scored = df.filter(F.col("predicted_sentiment").isNotNull())
    if not scored.isEmpty():
        (scored.select(*DELTA_COLS).write.format("delta").mode("append")
         .option("txnAppId", "sentiment_reviews").option("txnVersion", batch_id)   # chạy lại batch thì bỏ qua
         .save(config.SENTIMENT_REVIEWS))
    pg.upsert(df.select(*PG_COLS), "tiki_reviews", key=["review_id"])   # mọi review, kể cả không có nội dung
    df.unpersist()


def start(spark):
    silver = (spark.readStream.format("delta")
              .option("maxFilesPerTrigger", config.MAX_FILES_PER_TRIGGER)
              .load(config.SILVER_REVIEWS))
    return (score(silver).writeStream.queryName("sentiment_reviews")
            .foreachBatch(write_batch)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/sentiment_reviews")
            .trigger(processingTime=config.TRIGGER)
            .start())
