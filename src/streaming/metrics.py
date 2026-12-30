"""Driver-side JSONL metrics; no additional Spark actions or database writes."""
import json
import logging
import os
import time
from contextlib import contextmanager

from pyspark.sql.streaming import StreamingQueryListener

from src.common import config

log = logging.getLogger(__name__)


def record(kind, value):
    if not config.PIPELINE_PROGRESS_DIR:
        return
    try:
        os.makedirs(config.PIPELINE_PROGRESS_DIR, exist_ok=True)
        with open(os.path.join(config.PIPELINE_PROGRESS_DIR, kind + ".jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(value, ensure_ascii=False) + "\n")
    except OSError:
        log.exception("Cannot write pipeline metrics")


@contextmanager
def stage(query, batch_id, name):
    started = time.perf_counter()
    succeeded = False
    try:
        yield
        succeeded = True
    finally:
        record("stages", {"query": query, "batch_id": batch_id, "stage": name,
                          "seconds": time.perf_counter() - started,
                          "succeeded": succeeded, "timestamp": time.time()})


class ProgressListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        record("progress", json.loads(event.progress.json))

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        record("terminated", {"id": str(event.id), "exception": event.exception})
