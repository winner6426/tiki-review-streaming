import argparse 
import glob
import itertools 
import json
import logging 
import os 
import time 

import pyarrow.parquet as pq 
from kafka import KafkaProducer

from src.common import config 
from src.common.schema import SCHEMA_VERSION

log = logging.getLogger(__name__)

ROUND_OFFSET = 10**10 

def iter_rows(path: str, batch_size: int = 5000): 
    files = [path] if path.endswith(".parquet") else sorted(glob.glob(os.path.join(path, "year=*", "*parquet")))
    if not files: 
        raise SystemExit("Không tìm thấy file parquet. (chạy ingestion.prepare chưa ?)")
    for f in files:     
        for batch in pq.ParquetFile(f).iter_batches(batch_size = batch_size):
            yield from batch.to_pylist()  

def to_message(row: dict, what: str, round_: int, source: str) -> dict: 
    msg = dict(row) 
    msg["crawled_at"] = int(time.time()) 
    msg["source"] = source 
    msg["schema_version"] = SCHEMA_VERSION 
    if what == "reviews": 
        msg["review_id"] = row["review_id"] + round_ * ROUND_OFFSET 
        msg["replay_round"] = round_

    return msg 

def make_producer() ->KafkaProducer: 
    return KafkaProducer(
        bootstrap_servers = config.KAFKA_BOOTSTRAP,
            key_serializer = lambda k: str(k).encode(),
            value_serializer = lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all", # chỉ gửi xong khi kafka đã ghi chắc chắn 
            retries = 5, # lỗi mạng tạm thời thì retry 
            linger_ms = 20, # chờ max time để gom nhiều msg thành 1 lần gửi 
            compression_type = "gzip",
        )

def main(): 
    ap = argparse.ArgumentParser(description = "Phát kho replay vào kafka với tốc độ cố định") 
    ap.add_argument("--what", choices=["reviews", "products"], default="reviews")   # choices: chỉ nhận 2 giá trị này
    ap.add_argument("--rate", type=float, default=300, help="message mỗi giây")    # type=float: đổi chuỗi -> số
    ap.add_argument("--rounds", type=int, default=1, help="số vòng phát lại, 0 = lặp mãi")
    ap.add_argument("--start-round", type=int, default=0)   
    ap.add_argument("--limit", type=int, help="mỗi vòng chỉ gửi N message (để test)")   # không truyền -> None
    ap.add_argument("--source", default="replay")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")

    # chọn file nguồn và topic đích 
    if args.what == "reviews":   
        path, topic = os.path.join(config.SOURCE_REPLAY, "reviews"), config.TOPIC_REVIEWS
    else: 
        path, topic = os.path.join(config.SOURCE_REPLAY, "products.parquet"), config.TOPIC_PRODUCTS
    rounds = (itertools.count(args.start_round) if args.rounds == 0 # đếm vòng từ 0,1,2...inf
              else range(args.start_round, args.start_round + args.rounds)) # N vòng

    producer = make_producer() 
    sent, t0 = 0, time.perf_counter() 

    # gửi  
    try: 
        for r in rounds: 
            rows = iter_rows(path) 
            if args.limit: 
                rows = itertools.islice(rows, args.limit) 
            for row in rows: 
                # bỏ vào hàng đợi , chia msg cùng key vào 1 partition -> review của 1 sản phẩm luôn giữ đúng thứ tự 
                producer.send(topic, key = row["product_id"], value = to_message(row, args.what, r, args.source))
                sent += 1 
                ahead = t0 + sent / args.rate - time.perf_counter() 
                if ahead > 0.005: 
                    time.sleep(ahead) 

                if sent % 10000 == 0: 
                    log.info("vòng %d: đã gửi %d, %.0f msg/s", r, sent, sent / (time.perf_counter() - t0))
                #   %d: số nguyên, %.0f: số thực làm tròn 0 chữ số lẻ
            log.info("Xong vòng %d", r)
    except KeyboardInterrupt: 
        log.info("Dừng") 
    finally: 
        producer.flush() # đợi gửi hết msg còn trong hàng đợi 
        producer.close() 
        log.info("Tổng cộng %d message trong %.0f giây", sent, time.perf_counter() - t0)

if __name__ == "__main__": 
    main() 
    

                    

