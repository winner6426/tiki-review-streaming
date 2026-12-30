"""
Tạo spark session và đọc kafka, dùng chung cho query streaming và job batch 
"""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession 
from src.common import config 

def get_spark(app: str) -> SparkSession: 
    """
    Tạo hoặc lấy spark session
    """

    spark = (SparkSession.builder 
             .appName(app)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.scheduler.allocation.file", str(Path(__file__).with_name("fairscheduler.xml")))
             .getOrCreate()) # tạo mới / trả về 

    spark.sparkContext.setLogLevel("WARN") 
    return spark 

def read_kafka(spark: SparkSession, topic: str) -> DataFrame: 
    """ 
    return 1 df streaming đọc từ topic kafka 
    mỗi dòng là 1 msg, chưa đọc 
    """

    return (spark.readStream  # đọc liên tục 
            .format("kafka") 
            .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SPARK)
            .option("subscribe", topic) 
            .option("startingOffsets", "earliest") # đọc từ msg cũ nhất, các lần sau đọc từ offset trong checkpoint
            .option("maxOffsetsPerTrigger", config.MAX_OFFSETS_PER_TRIGGER) # mỗi micro batch lấy tối đa N msg 
            .option("failOnDataLoss", "false") # msg bị kafka xóa(hết hạn) trước khi spark đọc thì skip
            .load())


