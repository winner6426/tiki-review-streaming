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

def ensure_tables(spark): 
    """
    Tạo bảng silver/reviewss rỗng trước khi chạy 
    """

    if not DeltaTable.isDeltaTable(spark, config.SILVER_REVIEWS): 
        empty = T.clean_reviews(T.flag_valid_reviews(
            T.parse(spark.createDataFrame([], T.KAFKA_SCHEMA), REVIEW_DDL)))
        # chạy các hàm làm sạch trên df 
        empty.write.format("delta").partitionBy("review_month").save(config.SILVER_REVIEWS)

def merge_reviews(batch_df, batch_id): 
    """ 
    Như cái tên hàm 
    """

    spark = batch_df.sparkSession 
    batch_df.persist() 
    # persist: giữ batch trong bộ nhớ (dùng batch được 2 lần: lọc lỗi, lọc hợp lệ)
    # không có persist thì mỗi lần dùng spark phải đọc lại kafka từ đầu batch

    bad = batch_df.filter(~F.col("valid")) # ~: not
    if not bad.isEmpty():
        (bad.select("json", "ingest_ts", "partition", "offset")
         .withColumn("batch_id", F.lit(batch_id))
         .write.format("delta").mode("append")
         .option("txnAppId", "quarantine_reviews").option("txnVersion", batch_id) # chạy lại batch thì bỏ qua
         .save(config.QUARANTINE_REVIEWS))

    # dropDuplicates bắt buộc: MERGE chỉ whenNotMatchedInsert sẽ chèn cả 2 bản trùng trong cùng 1 batch
    good = T.clean_reviews(batch_df.filter("valid")).dropDuplicates(["review_id"])
    if not good.isEmpty():
        (DeltaTable.forPath(spark, config.SILVER_REVIEWS).alias("t")
         .merge(good.alias("s"), "t.review_id = s.review_id")
         .whenNotMatchedInsertAll()
         .execute())

    batch_df.unpersist() 

def start(spark): 
    parsed = T.flag_valid_reviews(T.parse(read_kafka(spark, config.TOPIC_REVIEWS), REVIEW_DDL))
    return (parsed.writeStream.queryName("silver_reviews")
            .foreachBatch(merge_reviews)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/silver_reviews")
            .trigger(processingTime = config.TRIGGER)
            .start())

PRODUCT_PG_COLS = ["product_id", "name", "brand_name", "price", "list_price",
                   "discount_rate", "crawled_at"]

def merge_products(batch_df, batch_id): 
    spark = batch_df.sparkSession 
    df = T.clean_products(batch_df).dropDuplicates(["product_id", "crawled_at"]).persist() 
    # PK: (product_id, crawled_at)
    if not df.isEmpty(): 
        if not DeltaTable.isDeltaTable(spark, config.SILVER_PRODUCTS): 
            df.limit(0).write.format("delta").save(config.SILVER_PRODUCTS)
            # batch đầu tiên tạo bảng rỗng 
        
        (DeltaTable.forPath(spark, config.SILVER_PRODUCTS).alias("t")
         .merge(df.alias("s"), "t.product_id = s.product_id AND t.crawled_at = s.crawled_at")
         .whenNotMatchedInsertAll()
         .execute())
        pg.upsert(df.select(*PRODUCT_PG_COLS), "tiki_products", 
                  key = ["product_id", "crawled_at"], touch_updated_at = False) 
        # bảng tiki_prodcut k có cột update_at

    df.unpersist() 

def start_products(spark): 
    parsed = T.parse(read_kafka(spark, config.TOPIC_PRODUCTS), PRODUCT_DDL)
    return (parsed.writeStream.queryName("silver_products")
            .foreachBatch(merge_products)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/silver_products")
            .trigger(processingTime = config.TRIGGER)
            .start())


                    


