"""
Nạp model sentiment và chấm điểm. Được gọi trong pandas_udf của Q3, tức chạy trên executor.
"""
import numpy as np
import pandas as pd

from src.common import config

_model = None          # mỗi Python worker nạp 1 lần, các batch sau dùng lại


def get_model():
    global _model
    if _model is None:
        import joblib
        _model = joblib.load(config.SENTIMENT_MODEL)
    return _model


def predict(texts: pd.Series) -> pd.DataFrame:
    """
    texts: cột content của silver. Trả về label ('positive'/'negative') và score = P(tích cực).
    Review ngắn hơn MIN_CONTENT_LEN trả về NULL cả hai cột.
    """
    texts = texts.fillna("")
    ok = (texts.str.len() >= config.MIN_CONTENT_LEN).to_numpy()
    score = np.full(len(texts), np.nan, dtype="float32")
    if ok.any():
        score[ok] = get_model().predict_proba(texts[ok].tolist())[:, 1]
    label = np.where(score >= 0.5, "positive", "negative").astype(object)
    label[~ok] = None
    return pd.DataFrame({"label": label, "score": score})       # NaN -> NULL khi Spark nhận về
