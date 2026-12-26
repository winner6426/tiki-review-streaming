import logging 
import time 

from src.common.spark import get_spark 
from src.streaming import bronze, sentiment, silver, windows 

log = logging.getLogger("pipeline") 

STARTERS = { 
    "bronze_reviews": bronze.start, 
    "bronze_products": bronze.start_products, 
    "silver_reviews": silver.start, 
    "silver_products": silver.start_products, 
    "sentiment_reviews": sentiment.start,     # Q3: silver -> model -> sentiment/reviews + tiki_reviews
    "window_sentiment": windows.start,        # Q4: sentiment/reviews -> cửa sổ 1 phút -> live_sentiment
}

def start(spark, name): 
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", name) 
    q = STARTERS[name](spark) 
    log.info("Đã chạy query %s", name) 
    return q 

def main(): 
    logging.basicConfig(level = logging.INFO, format = "%(asctime)s %(levelname)-7s%(message)s")
    spark = get_spark("tiki-pipeline") 
    silver.ensure_tables(spark)       # Q3 đọc silver, Q4 đọc sentiment: bảng phải có trước
    sentiment.ensure_table(spark)

    running = {name: start(spark, name) for name in STARTERS} 
    while True: 
        try: 
            spark.streams.awaitAnyTermination() 
            # chờ tới khi query dừng 
        except Exception as e: 
            log.error("Query bị lỗi: %s", str(e).splitlines()[0])

        spark.streams.resetTerminated() 

        for name, query in list(running.items()): 
            if not query.isActive: 
                log.warning("Query %s đã dừng, khởi động lại sau 30s", name) 
                time.sleep(30) 
                running[name] = start(spark, name) 

if __name__ == "__main__": 
    main() 
    