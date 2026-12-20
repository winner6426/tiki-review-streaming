""" 
In số dòng các bảng delta của pipeline 
"""

from delta.tables import DeltaTable 
from pyspark.sql import SparkSession 
from pyspark.sql import functions as F 

from src.common import config 

TABLES = { 
    "bronze/reviews": config.BRONZE_REVIEWS, 
    "bronze/products": config.BRONZE_PRODUCTS, 
    "silver/reviews": config.SILVER_REVIEWS,
    "silver/products": config.SILVER_PRODUCTS,
    "quarantine/reviews": config.QUARANTINE_REVIEWS,
    "sentiment/reviews": config.SENTIMENT_REVIEWS,
}

spark = (SparkSession.builder
         .master("local[2]")
         .appName("count_tables") 
         .config("spark.databricks.delta.snapshotPartitions", "2") 
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN") 

for name, path in TABLES.items(): 
    if not DeltaTable.isDeltaTable(spark, path): 
        print(f"{name:20} (chưa có)")
        continue 
    df = spark.read.format("delta").load(path) 
    line = f"{name:20} {df.count():>8,} dòng" 

    if name == "silver/reviews": 
        n_ids = df.select(F.countDistinct("review_id")).first()[0]
        line += f" ({n_ids:,} review_id khác nhau)" 
    print(line) 

spark.stop()   