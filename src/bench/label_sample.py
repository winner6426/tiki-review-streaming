"""Tạo mẫu review để gán nhãn tay.

    docker compose exec spark-worker python3 -m src.bench.label_sample

- random:   300 review ngẫu nhiên từ test.parquet  -> đo độ chính xác thật của model
- hi_neg:   100 review 4–5 sao mà LR chấm P(tích cực) <= 0,2 (lấy từ stream.parquet)
- lo_pos:   100 review 1–2 sao mà LR chấm P(tích cực) >= 0,8 (lấy từ stream.parquet)

Cả test và stream đều thuộc các sản phẩm KHÔNG có trong train.
Ghi data/bench/eval/sample.csv (đủ thông tin) và to_label.csv (chỉ id + nội dung, để người gán nhãn
không nhìn thấy số sao hay điểm model).
"""
import os

import pandas as pd

from src.bench import models

DATA = os.getenv("BENCH_DATA", "/data/bench")
OUT = f"{DATA}/eval"


def main():
    os.makedirs(OUT, exist_ok=True)
    lr = models.get("lr")
    test = pd.read_parquet(f"{DATA}/test.parquet").drop_duplicates("content")
    stream = pd.read_parquet(f"{DATA}/stream.parquet").drop_duplicates("content")

    rnd = test.sample(300, random_state=1).assign(set="random")
    stream = stream[~stream["content"].isin(rnd["content"])].copy()
    stream["lr_score"] = lr.predict(stream["content"].tolist())[1]
    hi_neg = stream[(stream.rating >= 4) & (stream.lr_score <= 0.2)].sample(100, random_state=1).assign(set="hi_neg")
    lo_pos = stream[(stream.rating <= 2) & (stream.lr_score >= 0.8)].sample(100, random_state=1).assign(set="lo_pos")

    s = pd.concat([rnd, hi_neg, lo_pos], ignore_index=True)
    s["id"] = range(1, len(s) + 1)
    s = s.sample(frac=1, random_state=2)                 # trộn lẫn 3 nhóm để người gán không biết câu thuộc nhóm nào
    s[["id", "set", "review_id", "product_id", "rating", "content"]].to_csv(f"{OUT}/sample.csv", index=False)
    s[["id", "content"]].to_csv(f"{OUT}/to_label.csv", index=False)
    print(s["set"].value_counts().to_dict())


if __name__ == "__main__":
    main()
