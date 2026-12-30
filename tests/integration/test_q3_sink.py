"""Real Delta retries with an injected PostgreSQL failure (no production tables)."""
import datetime

import pytest
from pyspark.sql import SparkSession

from src.common import config
from src.streaming import sentiment


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("test-q3-sink")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def scored_batch(spark, *ids):
    ts = datetime.datetime(2026, 12, 30)
    rows = [(i, 2, 5, "Nội dung review hợp lệ" if i == 1 else "ok", i == 1,
             ts, None, None, "positive", "positive" if i == 1 else None,
             0.9 if i == 1 else None, False if i == 1 else None, "test", ts, ts, ts)
            for i in ids]
    ddl = ("review_id long, product_id long, rating int, content string, has_content boolean, "
           "created_at timestamp, purchased_at timestamp, customer_hash string, sentiment_by_rating string, "
           "predicted_sentiment string, sentiment_score float, is_mismatch boolean, model_name string, "
           "crawled_at timestamp, ingest_ts timestamp, predicted_at timestamp")
    return spark.createDataFrame(rows, ddl)


def test_delta_retry_after_postgres_failure_and_empty_scored_batch(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "SENTIMENT_REVIEWS", str(tmp_path / "sentiment"))
    monkeypatch.setattr(config, "PIPELINE_PROGRESS_DIR", str(tmp_path / "metrics"))
    sentiment.ensure_table(spark)
    received = {}
    attempts = []

    def sink(df, table, key):
        attempts.append(table)
        if len(attempts) == 1:
            raise RuntimeError("injected PostgreSQL failure")
        for row in df.collect():
            received[row.review_id] = row

    monkeypatch.setattr(sentiment.pg, "upsert", sink)
    batch = scored_batch(spark, 1, 2)
    with pytest.raises(RuntimeError, match="injected PostgreSQL failure"):
        sentiment.write_batch(batch, 0)
    assert not batch.is_cached
    assert spark.read.format("delta").load(config.SENTIMENT_REVIEWS).count() == 1
    sentiment.write_batch(batch, 0)
    assert spark.read.format("delta").load(config.SENTIMENT_REVIEWS).count() == 1
    assert set(received) == {1, 2}
    assert received[2].predicted_sentiment is None
    # Unscored-only and empty appends must not change the downstream row set.
    sentiment.write_batch(scored_batch(spark, 3), 1)
    sentiment.write_batch(scored_batch(spark), 2)
    assert spark.read.format("delta").load(config.SENTIMENT_REVIEWS).count() == 1
    assert set(received) == {1, 2, 3}
    assert not batch.is_cached
