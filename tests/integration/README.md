# Pipeline integration checks

These tests use real Kafka and Delta Lake, with Spark running in local mode in
the existing Spark image. Each Kafka test creates a unique `test.q1q2.*` topic
and deletes it at the end. Delta data and checkpoints use pytest temporary paths;
the application topics and `/data/lake` are not modified.

Run from the repository root (Docker Desktop must be running):

```powershell
docker compose up -d kafka kafka-init spark-master spark-worker postgres
docker compose cp tests/. spark-master:/opt/app/tests
docker compose exec -T -e PYTHONPATH=/opt/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip spark-master python3 -m pytest tests/unit tests/integration/test_q1_q2.py tests/integration/test_q3_sink.py tests/integration/test_measure.py -q --tb=short
```

The Python path includes Spark and Py4J because the image exposes them through
`spark-submit`, rather than installing `pyspark` into Python's site-packages.
The current image already contains pytest. A rebuilt image may need pytest
installed before using this command.

Coverage:

- Q1 preserves message values, keys, timestamps, and Kafka coordinates.
- Q1 resumes from the same checkpoint without duplicating committed messages.
- Q2 rejects malformed messages and invalid field types.
- Q2 deduplicates review IDs within a batch and across batches/replays.
- Retrying a batch does not duplicate quarantine records.
- An empty batch succeeds.
- Failed writes release the cached batch before the query retries.
- Kafka replay and repeated query restarts preserve expected row counts.

The Kafka integration scenario expects `(bronze, silver, quarantine)` counts of
`(3, 1, 1)` initially, the same counts after restart, and `(7, 2, 2)` after replay
plus one new review, again unchanged after restart.

`test_q3_sink.py` writes real temporary Delta tables and injects a PostgreSQL
failure. It checks retry after a successful Delta commit, short reviews retained
in the serving output, and cache release. The PostgreSQL sink is mocked there.

`test_measure.py` uses real PostgreSQL with session-local temporary tables to
check the evaluation SQL when two replay rounds share Q4 windows. It does not
modify the application's tables. Unit tests also cover bounded driver writes,
distributed fallback without dropped rows, and full consumption of stateful output.

These tests do not cover the product PostgreSQL sink, worker failure, or Kafka
retention loss. The full six-query benchmarks and per-window Q4 comparisons are
recorded separately in [TOI_UU_DO_TRE.md](../../docs/TOI_UU_DO_TRE.md).

Earlier verification (2026-12-27): **12 passed**, 1 PySpark `distutils`
deprecation warning, in 156.43 seconds. This includes the existing unit tests.
The new tests reproduced two Q2 defects before the fixes: a cached batch was
retained after a failed write, and an invalid optional integer field was silently
accepted after partial JSON parsing. Both regression checks now pass.

Verification on 2026-12-30: **18 passed**, 1 PySpark `distutils` deprecation warning, in 94.78 seconds. This run includes the Q1/Q2 Kafka/Delta checks, Q3 retry check, PostgreSQL overlap check, and unit tests. Spark SQL code generation was disabled for this configuration trial; the end-to-end performance result is recorded separately rather than inferred from test runtime.
