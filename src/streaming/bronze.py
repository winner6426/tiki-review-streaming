"""
Gom msg kafka -> delta bronze, giữ nguyên msg gốc 
- wrtieStream: ghi 1 df streaming. .start() khởi động 1 query 
chạy nền, cứ mỗi TRIGGER xử lý 1 micro-batch gồm msg mới 
- checkpoint: đã đọc tới offset nào của kafka 
- delta sink: delta ghi file data và commit vào transaction log 
cùng với offset -> chạy lại batch sẽ không bị ghi trùng
"""

from pyspark.sql import functions as F 

from src.common import config 
from src.common.spark import read_kafka 

def start(spark, topic = config.TOPIC_REVIEWS, path = config.BRONZE_REVIEWS, name = "bronze_reviews"): 
    """ 
    khởi động query bronze.
    """

    out = read_kafka(spark, topic).select(
        F.col("key").cast("string").alias("key"), 
        F.col("value").cast("string").alias("value"), 
        "topic", "partition", "offset", 
        F.col("timestamp").alias("ingest_ts"), 
        F.to_date("timestamp").alias("ingest_date"), 
    )
    trigger = config.PRODUCT_TRIGGER if topic == config.TOPIC_PRODUCTS else config.BRONZE_TRIGGER
    # Keep Kafka partition reads parallel; coalescing here serializes consumers.
    return (out.writeStream.format("delta")
            .queryName(name)
            .option("checkpointLocation", f"{config.CHECKPOINTS}/{name}")
            .partitionBy("ingest_date")
            .trigger(processingTime = trigger)
            .start(path)) # chạy nền, ghi vào path. trả về obj StreamingQuery

def start_products(spark): 
    return start(spark, topic = config.TOPIC_PRODUCTS, path = config.BRONZE_PRODUCTS, name = "bronze_products")




