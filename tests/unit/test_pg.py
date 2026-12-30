import sys
import types

from src.common import config
from src.streaming import pg


def test_empty_partition_does_not_connect(monkeypatch):
    monkeypatch.setattr(config, "PG_DRIVER_MAX_ROWS", 0)
    def unexpected_connection(**kwargs):
        raise AssertionError("An empty partition must not open a PostgreSQL connection")

    monkeypatch.setitem(sys.modules, "psycopg2", types.SimpleNamespace(connect=unexpected_connection))

    class EmptyFrame:
        columns = ["review_id"]

        def coalesce(self, partitions):
            assert partitions == config.PG_WRITE_PARTITIONS
            return self

        def foreachPartition(self, writer):
            writer(iter(()))

    pg.upsert(EmptyFrame(), "unused", key=["review_id"])


def test_small_batch_uses_bounded_driver_write(monkeypatch):
    monkeypatch.setattr(config, "PG_DRIVER_MAX_ROWS", 2)
    written = []
    monkeypatch.setattr(pg, "write_rows", lambda rows, *args: written.extend(rows))

    class Frame:
        columns = ["review_id"]

        def limit(self, n):
            assert n == 3
            return self

        def collect(self):
            return [(1,), (2,)]

        def coalesce(self, n):
            raise AssertionError("Small batches must not start an executor Python writer")

    pg.upsert(Frame(), "t", key=["review_id"])
    assert written == [(1,), (2,)]


def test_stateful_batch_is_fully_materialized_before_collect(monkeypatch):
    monkeypatch.setattr(config, "PG_DRIVER_MAX_ROWS", 2)
    calls = []
    monkeypatch.setattr(pg, "write_rows", lambda rows, *args: calls.append("write"))

    class Frame:
        columns = ["review_id"]
        is_cached = False

        def persist(self):
            calls.append("persist")

        def count(self):
            calls.append("count-all")
            return 1

        def collect(self):
            assert "count-all" in calls
            calls.append("collect")
            return [(1,)]

        def unpersist(self):
            calls.append("unpersist")

    pg.upsert(Frame(), "t", key=["review_id"], stateful=True)
    assert calls == ["persist", "count-all", "collect", "write", "unpersist"]


def test_large_batch_falls_back_without_losing_preview_rows(monkeypatch):
    monkeypatch.setattr(config, "PG_DRIVER_MAX_ROWS", 2)
    written = []
    monkeypatch.setattr(pg, "write_rows", lambda rows, *args: written.extend(rows))

    class Frame:
        columns = ["review_id"]

        def limit(self, n):
            assert n == 3
            return self

        def collect(self):
            return [(1,), (2,), (3,)]

        def coalesce(self, n):
            return self

        def foreachPartition(self, writer):
            writer(iter([(1,), (2,), (3,), (4,)]))

    pg.upsert(Frame(), "t", key=["review_id"])
    assert written == [(1,), (2,), (3,), (4,)]
