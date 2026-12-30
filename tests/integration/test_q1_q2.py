"""Q1/Q2 with real Kafka and Delta, using isolated topics and lake paths.

Run inside the Spark image with tests mounted/copied into /opt/app/tests:
    python3 -m pytest tests/integration/test_q1_q2.py -q
"""
import datetime
import json
import uuid

import pytest
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from pyspark.sql import SparkSession

from src.common import config
from src.common.schema import REVIEW_DDL
from src.streaming import bronze, silver, transforms as T


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("test-q1-q2")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    for query in session.streams.active:
        query.stop()
    session.stop()


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "SILVER_CHECKPOINT", None)
    for name, suffix in {
        "BRONZE_REVIEWS": "bronze/reviews", "BRONZE_PRODUCTS": "bronze/products",
        "SILVER_REVIEWS": "silver/reviews", "SILVER_PRODUCTS": "silver/products",
        "QUARANTINE_REVIEWS": "quarantine/reviews", "CHECKPOINTS": "checkpoints",
    }.items():
        monkeypatch.setattr(config, name, str(tmp_path / suffix))
    monkeypatch.setattr(config, "TRIGGER", "1 second")
    monkeypatch.setattr(config, "BRONZE_TRIGGER", "1 second")
    monkeypatch.setattr(config, "PIPELINE_PROGRESS_DIR", str(tmp_path / "metrics"))
    return tmp_path


def parsed(spark, messages):
    rows = [(None, msg.encode(), "test", 0, i, datetime.datetime(2026, 12, 1), 0)
            for i, msg in enumerate(messages)]
    return T.flag_valid_reviews(T.parse(spark.createDataFrame(rows, T.KAFKA_SCHEMA), REVIEW_DDL))


def review(review_id=1, **kwargs):
    return json.dumps(dict(review_id=review_id, product_id=2, rating=5,
                          created_at=1700000000, **kwargs), ensure_ascii=False)


@pytest.mark.parametrize("malformed", [
    review()[:-1] + ',"thank_count":oops}',
    review(thank_count="not-an-integer"),
])
def test_malformed_json_is_quarantined(spark, malformed):
    # PERMISSIVE parsing can preserve required fields even when the JSON is broken.
    assert parsed(spark, [malformed]).first().valid is False


def test_batch_retry_dedupe_and_empty_batch(spark, lake):
    silver.ensure_tables(spark)
    batch = parsed(spark, [review(), review(), "broken json"])
    silver.merge_reviews(batch, 0)
    silver.merge_reviews(batch, 0)
    assert spark.read.format("delta").load(config.SILVER_REVIEWS).count() == 1
    assert spark.read.format("delta").load(config.QUARANTINE_REVIEWS).count() == 1
    silver.merge_reviews(parsed(spark, [review(), review(2), "null"]), 1)
    silver.merge_reviews(parsed(spark, []), 2)
    assert spark.read.format("delta").load(config.SILVER_REVIEWS).count() == 2
    assert spark.read.format("delta").load(config.QUARANTINE_REVIEWS).count() == 2
    assert not batch.is_cached


def test_batch_cache_released_on_failure(spark, lake, monkeypatch):
    batch = parsed(spark, [review()])

    def fail(*args):
        raise RuntimeError("injected write failure")

    monkeypatch.setattr(silver.DeltaTable, "forPath", fail)
    with pytest.raises(RuntimeError, match="injected write failure"):
        silver.merge_reviews(batch, 0)
    cached = batch.is_cached
    batch.unpersist()
    assert not cached


def test_kafka_bronze_silver_checkpoint_restart(spark, lake, monkeypatch):
    topic = "test.q1q2." + uuid.uuid4().hex
    admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BOOTSTRAP_SPARK)
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])
    monkeypatch.setattr(config, "TOPIC_REVIEWS", topic)
    producer = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SPARK)
    queries = []

    def start():
        queries.append(bronze.start(spark, topic=topic, path=config.BRONZE_REVIEWS,
                                    name="test_bronze_reviews"))
        queries.append(silver.start(spark))

    def drain():
        for query in queries:
            query.processAllAvailable()
            assert query.exception() is None

    def stop():
        for query in queries:
            query.stop()
        queries.clear()

    def send(messages):
        for msg in messages:
            producer.send(topic, key=b"2", value=msg.encode()).get(timeout=30)
        producer.flush()

    def counts():
        return tuple(spark.read.format("delta").load(path).count() for path in (
            config.BRONZE_REVIEWS, config.SILVER_REVIEWS, config.QUARANTINE_REVIEWS))

    messages = [review(content="<b>Rất  tốt</b> 😍"), review(), "broken json"]
    try:
        silver.ensure_tables(spark)
        send(messages)
        start()
        drain()
        assert counts() == (3, 1, 1)
        raw = spark.read.format("delta").load(config.BRONZE_REVIEWS)
        assert sorted(r.value for r in raw.collect()) == sorted(messages)
        assert raw.select("topic", "partition", "offset").distinct().count() == 3
        assert all(r.key == "2" and r.ingest_ts is not None and r.ingest_date is not None
                   for r in raw.collect())
        stop()
        # Restart with the same checkpoints must not reread committed Kafka offsets.
        start()
        drain()
        assert counts() == (3, 1, 1)
        # Producer replay creates new Kafka offsets; Silver still deduplicates review IDs.
        send(messages + [review(2)])
        drain()
        assert counts() == (7, 2, 2)
        stop()
        start()
        drain()
        assert counts() == (7, 2, 2)
    finally:
        stop()
        producer.close()
        admin.delete_topics([topic])
        admin.close()
