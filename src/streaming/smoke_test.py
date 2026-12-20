"""Kiểm tra hạ tầng bước 1: Spark cluster chạy được, ghi/đọc/MERGE được Delta, đọc được Kafka.

    docker compose exec spark-master spark-submit src/streaming/smoke_test.py
"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

PATH = "/data/lake/_smoke_test"

spark = SparkSession.builder.appName("smoke-test").getOrCreate()
print("Spark", spark.version, "| master:", spark.sparkContext.master)

# 1. Ghi Delta, chạy trên executor của worker
spark.range(0, 1000).withColumnRenamed("id", "review_id") \
    .write.format("delta").mode("overwrite").save(PATH)

# 2. MERGE: 500 dòng trùng + 500 dòng mới → bảng phải còn 1500 dòng
src = spark.range(500, 1500).withColumnRenamed("id", "review_id")
(DeltaTable.forPath(spark, PATH).alias("t")
    .merge(src.alias("s"), "t.review_id = s.review_id")
    .whenNotMatchedInsertAll().execute())
n = spark.read.format("delta").load(PATH).count()
print("Delta sau MERGE:", n, "dòng", "OK" if n == 1500 else "SAI (mong đợi 1500)")

# 3. Lịch sử phiên bản (time travel)
DeltaTable.forPath(spark, PATH).history().select("version", "operation").show()

# 4. Đọc metadata Kafka
topics = (spark.read.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:19092")
          .option("subscribe", "tiki.reviews.raw")
          .load())
print("Kafka tiki.reviews.raw:", topics.count(), "message")

spark.stop()
