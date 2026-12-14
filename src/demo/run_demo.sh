#!/usr/bin/env bash
# Bật bản demo sentiment streaming: hạ tầng Docker + web UI. Chạy từ thư mục gốc repo:
#     bash src/demo/run_demo.sh          rồi mở http://localhost:8501 và bấm "Bắt đầu"
#     bash src/demo/run_demo.sh stop     dừng UI + job demo (container vẫn chạy)
set -e
export MSYS_NO_PATHCONV=1          # Git Bash trên Windows: không đổi đường dẫn /opt/... thành C:/...

if [ "$1" = "stop" ]; then
  curl -s -X POST localhost:8501/api/stop >/dev/null || true
  sleep 15
  docker compose exec spark-master bash -c "pkill -f src.demo.app; pkill -f demo/stream_job.py" || true
  echo "Đã dừng demo."
  exit 0
fi

docker compose up -d kafka postgres spark-master spark-worker
echo "Chờ Kafka sẵn sàng..."
until docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1; do sleep 3; done

docker compose exec spark-master bash -c "pkill -f src.demo.app" || true
docker compose exec -d spark-master bash -c "cd /opt/app && python3 -m src.demo.app > /tmp/demo_app.log 2>&1"
until curl -s localhost:8501/api/snapshot >/dev/null; do sleep 1; done
echo "Demo UI: http://localhost:8501"
