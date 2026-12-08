"""So sánh có / không làm sạch kiểu repo social-media-sentiment-analysis- trước TF-IDF.

    docker compose exec spark-worker python3 -m src.bench.try_clean

Giữ nguyên tham số tốt nhất đã dò trong train_ml.py, chỉ đổi bước tiền xử lý. Train trên
train.parquet, đo trên toàn bộ test.parquet (4.000 review, sản phẩm khác hẳn). Tốc độ đo 1 luồng,
lô 64 review như pandas_udf. Model của biến thể làm sạch lưu tạm ở models/try/, chưa thay model chính.
"""
import json
import os
import time

import joblib
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from sklearn.naive_bayes import ComplementNB
from sklearn.pipeline import make_pipeline, make_union
from sklearn.preprocessing import FunctionTransformer
from sklearn.svm import LinearSVC

from src.bench import textnorm
from src.bench.models import MODEL_DIR

DATA = os.getenv("BENCH_DATA", "/data/bench")
TOK_EMOJI = textnorm.TOKEN_PATTERN


def word(tok=None):
    kw = {"token_pattern": tok} if tok else {}
    return TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=200_000, sublinear_tf=True, **kw)


def char():
    return TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 5), min_df=3, max_features=300_000,
                           sublinear_tf=True)


def build(model, variant):
    pre = {"raw": [], "clean": [FunctionTransformer(textnorm.clean_list)],
           "clean_emoji": [FunctionTransformer(textnorm.clean_emoji_list)]}[variant]
    tok = TOK_EMOJI if variant == "clean_emoji" else None
    if model == "nb":
        return make_pipeline(*pre, word(tok), ComplementNB(alpha=0.3))
    if model == "lr":
        return make_pipeline(*pre, word(tok), LogisticRegression(C=10.0, class_weight="balanced", max_iter=3000))
    return make_pipeline(*pre, make_union(word(tok), char()), LinearSVC(C=0.3, class_weight="balanced"))


def speed(pipe, texts, chunk=64):
    pipe.predict(texts[:chunk])
    t = time.perf_counter()
    for i in range(0, len(texts), chunk):
        pipe.predict(texts[i:i + chunk])
    return round(len(texts) / (time.perf_counter() - t), 0)


def main():
    train = pd.read_parquet(f"{DATA}/train.parquet")
    test = pd.read_parquet(f"{DATA}/test.parquet")
    X, y = train["content"].tolist(), train["is_positive"].to_numpy()
    Xt, yt = test["content"].tolist(), test["is_positive"].to_numpy()
    out_dir = os.path.join(MODEL_DIR, "try")
    os.makedirs(out_dir, exist_ok=True)
    res = {}
    for model in ("nb", "lr", "svm"):
        for variant in ("raw", "clean", "clean_emoji"):
            t = time.time()
            pipe = build(model, variant).fit(X, y)
            fit_s = time.time() - t
            p = pipe.predict(Xt)
            r = {"macro_f1": round(f1_score(yt, p, average="macro"), 4),
                 "f1_neg": round(f1_score(~yt, ~p), 4),
                 "texts_per_s": speed(pipe, Xt), "fit_s": round(fit_s, 1)}
            res[f"{model}/{variant}"] = r
            print(model, variant, json.dumps(r), flush=True)
            if variant != "raw":
                joblib.dump(pipe, os.path.join(out_dir, f"{model}_{variant}.joblib"))
            json.dump(res, open(f"{DATA}/try_clean_results.json", "w"), indent=2)


if __name__ == "__main__":
    main()
