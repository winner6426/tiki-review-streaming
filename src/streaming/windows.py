"""
Q4: sentiment/reviews (readStream) -> cửa sổ trượt theo ingest_ts -> Postgres live_sentiment
"""
from pyspark.sql import functions as F

from src.common import config
from src.streaming import pg
from src.streaming.metrics import stage


def aggregate(s):
    """
    s: các dòng của sentiment/reviews. Trả về 1 dòng cho mỗi cửa sổ (WINDOW dài, trượt mỗi WINDOW_SLIDE)
    """
    return (s.withWatermark("ingest_ts", config.WATERMARK)
            .groupBy(F.window("ingest_ts", config.WINDOW, config.WINDOW_SLIDE))
            .agg(F.count("*").alias("n"),
                 F.sum((F.col("predicted_sentiment") == "positive").cast("int")).alias("n_pos"),
                 F.avg("sentiment_score").alias("avg_score"),
                 F.sum((F.col("rating") >= 4).cast("int")).alias("n_rating_pos"),
                 F.sum(F.col("is_mismatch").cast("int")).alias("n_mismatch"),
                 F.max("ingest_ts").alias("last_ingest_ts"))
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "n", "n_pos", "avg_score", "n_rating_pos", "n_mismatch", "last_ingest_ts"))


def write_batch(df, batch_id):
    with stage("window_sentiment", batch_id, "aggregate_and_postgres"):
        pg.upsert(df, "live_sentiment", key=["window_start"], stateful=True)


def start(spark):
    s = (spark.readStream.format("delta")
         .option("maxFilesPerTrigger", config.MAX_FILES_PER_TRIGGER)
         .load(config.SENTIMENT_REVIEWS)
         .filter(F.col("model_name") == config.MODEL_NAME))       # bảng có thể chứa kết quả của model cũ

    return (aggregate(s).writeStream.queryName("window_sentiment")
            .outputMode("update")            # đẩy giá trị tạm của cửa sổ đang mở -> đồ thị cập nhật ngay
            .foreachBatch(write_batch)
            .option("checkpointLocation", config.WINDOW_CHECKPOINT or f"{config.CHECKPOINTS}/window_sentiment")
            .trigger(processingTime=config.TRIGGER)
            .start())
