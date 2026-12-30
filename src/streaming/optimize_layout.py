"""One-off offline migration for the small development lake. Originals are retained.

Stop the pipeline first. New Q3/Q4 checkpoints rebuild downstream state; allow
backfill to finish before producing new events or measuring latency.
"""
import json
import os
from pathlib import Path
import shutil
from datetime import datetime, timezone

from src.common import config
from src.common.spark import get_spark
from src.streaming.control import pipelines
from src.streaming.sentiment import SENTIMENT_DDL


def main():
    if pipelines():
        raise SystemExit("Stop the pipeline before changing its layout")
    manifest = Path(config.LAKE) / "_layout.json"
    if manifest.exists():
        raise SystemExit("Layout already migrated; inspect its manifest before another migration")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    base = Path(config.LAKE) / "_optimized" / stamp
    target = str(base / "silver_reviews")
    spark = get_spark("optimize-small-lake")
    try:
        source = spark.read.format("delta").load(config.SILVER_REVIEWS).cache()
        count = source.count()
        (source.coalesce(1).write.format("delta")
         .option("delta.dataSkippingNumIndexedCols", "3")
         .option("delta.checkpointInterval", "100").save(target))
        copied = spark.read.format("delta").load(target).select(*source.columns)
        if copied.count() != count or source.exceptAll(copied).limit(1).count() or copied.exceptAll(source).limit(1).count():
            raise RuntimeError("Copy validation failed; original layout remains active")
        sentiment = str(base / "sentiment_reviews")
        (spark.createDataFrame([], SENTIMENT_DDL).write.format("delta")
         .option("delta.dataSkippingNumIndexedCols", "3")
         .option("delta.checkpointInterval", "100").save(sentiment))
        checkpoint = base / "checkpoints" / "silver_reviews"
        shutil.copytree(Path(config.CHECKPOINTS) / "silver_reviews", checkpoint)
        result = dict(created_at=stamp, copied_reviews=count,
                      original_silver=config.SILVER_REVIEWS,
                      original_sentiment=config.SENTIMENT_REVIEWS,
                      silver_reviews=target, sentiment_reviews=sentiment,
                      silver_checkpoint=str(checkpoint),
                      sentiment_checkpoint=str(base / "checkpoints" / "sentiment_reviews"),
                      window_checkpoint=str(base / "checkpoints" / "window_sentiment"))
        temporary = manifest.with_suffix(".tmp")
        temporary.write_text(json.dumps(result, indent=2))
        os.replace(temporary, manifest)
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
