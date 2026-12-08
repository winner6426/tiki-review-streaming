"""Train 3 model ML cổ điển (TF-IDF + NB / LR / SVM), có dò tham số.

    docker compose exec spark-worker python3 -m src.bench.train_ml

Nhãn: 4-5 sao = tích cực. Dò tham số trên tập validation tách THEO SẢN PHẨM (20% sản phẩm của
train.parquet), chọn bộ có macro-F1 cao nhất, rồi fit lại trên toàn bộ train.
Kết quả: data/bench/models/{nb,lr,svm}.joblib và train_info.json.
"""
import json
import os
import time

import joblib
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from sklearn.model_selection import GroupShuffleSplit
from sklearn.naive_bayes import ComplementNB
from sklearn.pipeline import make_pipeline, make_union
from sklearn.preprocessing import FunctionTransformer
from sklearn.svm import LinearSVC

from src.bench import textnorm
from src.bench.models import MODEL_DIR

DATA = os.getenv("BENCH_DATA", "/data/bench")


def word(**kw):
    # tiếng Việt viết tách âm tiết: n-gram 1-2 âm tiết bắt được phần lớn từ ghép ("giao hàng", "không tốt")
    return TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=200_000, sublinear_tf=True, **kw)


def char():
    # n-gram ký tự chịu được lỗi gõ, viết tắt, không dấu ("k tốt", "ko", "sp")
    return TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 5), min_df=3, max_features=300_000,
                           sublinear_tf=True)


# mỗi model: hàm dựng pipeline theo tham số + lưới tham số thử
GRID = {
    "nb": (lambda a: make_pipeline(word(), ComplementNB(alpha=a)), [0.1, 0.3, 1.0]),
    # LR có thêm bước làm sạch + teencode + giữ emoji (textnorm.py): test macro-F1 0,8435 -> 0,8518,
    # bootstrap 95% CI của mức tăng [+0,0004; +0,0153]. NB và SVM thử cũng vậy nhưng không tăng rõ nên giữ nguyên.
    "lr": (lambda c: make_pipeline(FunctionTransformer(textnorm.clean_emoji_list),
                                   word(token_pattern=textnorm.TOKEN_PATTERN), LogisticRegression(C=c, class_weight="balanced", max_iter=3000)),
           [1.0, 4.0, 10.0]),
    "svm": (lambda c: make_pipeline(make_union(word(), char()), LinearSVC(C=c, class_weight="balanced")),
            [0.1, 0.3, 1.0]),
}


def main():
    train = pd.read_parquet(f"{DATA}/train.parquet")
    tr, va = next(GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=0)
                  .split(train, groups=train["product_id"]))
    X, y = train["content"], train["is_positive"]
    os.makedirs(MODEL_DIR, exist_ok=True)
    info = {}
    for name, (build, values) in GRID.items():
        tried = {}
        for v in values:
            t = time.time()
            pipe = build(v).fit(X.iloc[tr], y.iloc[tr])
            tried[v] = round(f1_score(y.iloc[va], pipe.predict(X.iloc[va]), average="macro"), 4)
            print(f"{name} param={v}: val macro-F1 {tried[v]} ({time.time() - t:.0f}s)", flush=True)
        best = max(tried, key=tried.get)
        t = time.time()
        pipe = build(best).fit(X, y)
        path = os.path.join(MODEL_DIR, f"{name}.joblib")
        joblib.dump(pipe, path)
        info[name] = {"tried": tried, "best_param": best, "train_rows": len(train),
                      "fit_s": round(time.time() - t, 1), "size_mb": round(os.path.getsize(path) / 2**20, 1)}
        print(name, json.dumps(info[name]), flush=True)
    json.dump(info, open(os.path.join(MODEL_DIR, "train_info.json"), "w"), indent=2)


if __name__ == "__main__":
    main()
