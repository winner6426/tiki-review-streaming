"""Hằng số dùng chung cho app.py (chạy bằng python thường) và stream_job.py (chạy bằng spark-submit)."""
PG = dict(host="postgres", dbname="tiki", user="tiki", password="tiki")
TOPIC = "tiki.reviews.demo"
READY, STOP = "/tmp/demo_job.ready", "/tmp/demo_job.stop"
