"""
docker compose exec spark-master python3 -m pytest tests -q
"""
import datetime

import pytest
from pyspark.sql import SparkSession

from src.common.schema import REVIEW_DDL
from src.streaming import pg
from src.streaming import transforms as T


@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder.master("local[1]").appName("test")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


def kafka_df(spark, *jsons):
    ts = datetime.datetime(2026, 11, 15)
    rows = [(None, j.encode(), "t", 0, i, ts, 0) for i, j in enumerate(jsons)]
    return spark.createDataFrame(rows, T.KAFKA_SCHEMA)


def test_valid_flag(spark):
    df = T.flag_valid_reviews(T.parse(kafka_df(
        spark,
        '{"review_id":1,"product_id":2,"rating":5,"created_at":1700000000}',
        'không phải json',
        '{"review_id":3,"product_id":2,"rating":9,"created_at":1700000000}',   # rating sai
        '{"product_id":2,"rating":4,"created_at":1700000000}',                 # thiếu review_id
    ), REVIEW_DDL))
    assert [r.valid for r in df.orderBy("offset").collect()] == [True, False, False, False]


def test_clean(spark):
    df = T.clean_reviews(T.flag_valid_reviews(T.parse(kafka_df(
        spark,
        '{"review_id":1,"product_id":2,"rating":2,"content":"<b>Hàng  tệ quá</b> 😡","created_at":1700000000}',
    ), REVIEW_DDL)))
    r = df.first()
    assert r.content == "Hàng tệ quá 😡"
    assert r.has_content is True
    assert r.sentiment_by_rating == "negative"
    assert r.review_month == "2023-11"
    assert "_corrupt_record" not in df.columns
    assert "parse_error" not in df.columns


def test_upsert_sql():
    sql = pg.upsert_sql("t", ["a", "b"], key=["a"])
    assert sql == ("INSERT INTO t (a, b) VALUES %s "
                   "ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b, updated_at = now()")
    assert pg.upsert_sql("t", ["a"], key=["a"], touch_updated_at=False).endswith("DO NOTHING")
