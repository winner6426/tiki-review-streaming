"""
Train model sentiment cho pipeline: làm sạch teencode + TF-IDF + Logistic Regression.

    docker compose exec spark-worker python3 -m src.sentiment.train

Tham số lấy từ kết quả dò ở src/bench/train_ml.py (C = 10) và src/bench/try_clean.py (clean_emoji).
Ghi data/models/lr.joblib + lr.json.
"""
import argparse
import datetime
import json
import os
import time

import joblib
import pandas as pd
import sklearn
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import f1_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer

from src.common import config
from src.sentiment import textnorm


def build(C: float = 10.0):
    """
    Làm sạch nằm TRONG model -> lúc streaming gọi predict tự làm sạch y hệt lúc train
    """
    return make_pipeline(
        FunctionTransformer(textnorm.clean_emoji_list),
        TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=200_000, sublinear_tf=True,
                        token_pattern=textnorm.TOKEN_PATTERN),
        LogisticRegression(C=C, class_weight="balanced", max_iter=3000),
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", default="/data/bench/train.parquet")
    ap.add_argument("--test", default="/data/bench/test.parquet")
    ap.add_argument("--C", type=float, default=10.0)
    ap.add_argument("--out", default=config.SENTIMENT_MODEL)
    args = ap.parse_args()

    train, test = pd.read_parquet(args.train), pd.read_parquet(args.test)
    t = time.time()
    pipe = build(args.C).fit(train["content"].tolist(), train["is_positive"].to_numpy())
    fit_s = time.time() - t
    pred = pipe.predict(test["content"].tolist())

    info = {
        "model_name": config.MODEL_NAME,
        "C": args.C,
        "train_rows": len(train),
        "test_rows": len(test),
        "test_macro_f1": round(f1_score(test["is_positive"], pred, average="macro"), 4),
        "sklearn": sklearn.__version__,
        "fit_s": round(fit_s, 1),
        "trained_at": datetime.datetime.now().isoformat(timespec="seconds"),
    }
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    joblib.dump(pipe, args.out + ".tmp")
    os.replace(args.out + ".tmp", args.out)          # ghi xong mới thay -> executor không đọc phải file dở
    with open(args.out.replace(".joblib", ".json"), "w") as f:
        json.dump(info, f, indent=2)
    print(json.dumps(info, indent=2))


if __name__ == "__main__":
    main()
