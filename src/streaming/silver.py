"""
Kafka -> parse -> clean -> MERGE vào silver
"""

from delta.tables import DeltaTable 
from pyspark.sql import functions as F 

from src.common import config 
from src.common.schema import PRODUCT_DDL, REVIEW_DDL 
from src.common.spark import read_kafka 
from src.streaming import pg 
from src.streaming import transforms as T 
from src.streaming.metrics import stage

def ensure_tables(spark): 
    """
    Tạo bảng silver/reviewss rỗng trước khi chạy 
    """

    if not DeltaTable.isDeltaTable(spark, config.SILVER_REVIEWS): 
        empty = T.clean_reviews(T.flag_valid_reviews(
            T.parse(spark.createDataFrame([], T.KAFKA_SCHEMA), REVIEW_DDL)))
        # chạy các hàm làm sạch trên df 
        (empty.write.format("delta")
         .option("delta.dataSkippingNumIndexedCols", "3")
         .option("delta.checkpointInterval", "100").save(config.SILVER_REVIEWS))

def merge_reviews(batch_df, batch_id): 
    """ 
    Như cái tên hàm 
    """

    spark = batch_df.sparkSession
    # Stateless foreachBatch work can use the smaller shuffle even when an
    # existing streaming checkpoint restores its old SQL configuration.
    spark.conf.set("spark.sql.shuffle.partitions", config.BATCH_SHUFFLE_PARTITIONS)
    batch_df.persist()
    # persist: giữ batch trong bộ nhớ (dùng batch được 2 lần: lọc lỗi, lọc hợp lệ)
    # Tái sử dụng cùng batch, tránh tính lại source/parse cho mỗi action.

    try:
        # Một action cho cả hai nhánh. isEmpty() trên nhánh lỗi rỗng có thể
        # khởi chạy nhiều job để lần lượt tìm dòng trong các partition.
        with stage("silver_reviews", batch_id, "classify"):
            counts = batch_df.agg(F.count("*").alias("total"),
                                  F.sum(F.col("valid").cast("long")).alias("good")).first()
        good_count = counts.good or 0
        if counts.total > good_count:
            with stage("silver_reviews", batch_id, "quarantine"):
                (batch_df.filter(~F.col("valid"))
                 .select("json", "ingest_ts", "partition", "offset")
                 .withColumn("batch_id", F.lit(batch_id))
                 .coalesce(config.DELTA_WRITE_PARTITIONS)
                 .write.format("delta").mode("append")
                 .option("txnAppId", "quarantine_reviews").option("txnVersion", batch_id)
                 .save(config.QUARANTINE_REVIEWS))

        # MERGE insert-only vẫn cần loại trùng trong cùng batch.
        if good_count:
            good = (T.clean_reviews(batch_df.filter("valid"))
                    .dropDuplicates(["review_id"]).coalesce(config.DELTA_WRITE_PARTITIONS))
            with stage("silver_reviews", batch_id, "merge"):
                (DeltaTable.forPath(spark, config.SILVER_REVIEWS).alias("t")
                 .merge(good.alias("s"), "t.review_id = s.review_id")
                 .whenNotMatchedInsertAll()
                 .execute())
    finally:
        # Query có thể được khởi động lại sau lỗi ghi; luôn giải phóng batch cũ.
        batch_df.unpersist()

def start(spark): 
    parsed = T.flag_valid_reviews(T.parse(read_kafka(spark, config.TOPIC_REVIEWS), REVIEW_DDL))
    return (parsed.writeStream.queryName("silver_reviews")
            .foreachBatch(merge_reviews)
            .option("checkpointLocation", config.SILVER_CHECKPOINT or f"{config.CHECKPOINTS}/silver_reviews")
            .trigger(processingTime = config.TRIGGER)
            .start())

PRODUCT_PG_COLS = ["product_id", "name", "brand_name", "price", "list_price",
                   "discount_rate", "crawled_at"]

def merge_products(batch_df, batch_id): 
    spark = batch_df.sparkSession 
    df = T.clean_products(batch_df).dropDuplicates(["product_id", "crawled_at"]).persist() 
    # PK: (product_id, crawled_at)
    try:
        if not df.isEmpty():
            if not DeltaTable.isDeltaTable(spark, config.SILVER_PRODUCTS):
                df.limit(0).write.format("delta").save(config.SILVER_PRODUCTS)
            (DeltaTable.forPath(spark, config.SILVER_PRODUCTS).alias("t")
             .merge(df.coalesce(config.DELTA_WRITE_PARTITIONS).alias("s"),
                    "t.product_id = s.product_id AND t.crawled_at = s.crawled_at")
             .whenNotMatchedInsertAll().execute())
            pg.upsert(df.select(*PRODUCT_PG_COLS), "tiki_products",
                      key=["product_id", "crawled_at"], touch_updated_at=False)
    finally:
        df.unpersist()

def start_products(spark): 
    parsed = T.parse(read_kafka(spark, config.TOPIC_PRODUCTS), PRODUCT_DDL)
    return (parsed.writeStream.queryName("silver_products")
            .foreachBatch(merge_products)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/silver_products")
            .trigger(processingTime = config.PRODUCT_TRIGGER)
            .start())


                    


