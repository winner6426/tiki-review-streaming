"""
Test hàm gom cửa sổ của Q4 trên DataFrame tĩnh (withWatermark không làm gì khi không phải stream).
"""
import datetime

import pytest
from pyspark.sql import SparkSession

from src.streaming import windows
from src.streaming.sentiment import SENTIMENT_DDL


@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder.master("local[1]").appName("test")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


def test_sliding_window(spark):
    t = datetime.datetime(2026, 12, 1, 10, 0, 5)
    rows = [  # review_id, product_id, rating, predicted, score, mismatch, model, ingest_ts, predicted_at
        (1, 1, 5, "positive", 0.9, False, "m", t, t),
        (2, 1, 1, "negative", 0.1, False, "m", t, t),
        (3, 1, 5, "negative", 0.1, True, "m", t, t),
    ]
    out = windows.aggregate(spark.createDataFrame(rows, SENTIMENT_DDL)).collect()
    # cửa sổ 1 phút trượt 10 giây: thời điểm 10:00:05 nằm trong 6 cửa sổ (09:59:10 ... 10:00:00)
    assert len(out) == 6
    for r in out:
        assert (r.n, r.n_pos, r.n_rating_pos, r.n_mismatch) == (3, 1, 2, 1)
        assert r.window_start <= t < r.window_end
