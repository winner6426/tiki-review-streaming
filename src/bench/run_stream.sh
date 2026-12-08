#!/usr/bin/env bash
# Một lần đo latency streaming cho 1 model (chạy trên máy, từ thư mục gốc repo):
#   bash src/bench/run_stream.sh phobert 5,20 90
# Các bước: bật job Spark -> phát review ở từng tốc độ -> chờ xử lý nốt -> dừng job -> tính p50/p95/p99.
set -euo pipefail
export MSYS_NO_PATHCONV=1           # Git Bash trên Windows: không tự đổi /data/... thành C:/...
MODEL=$1
RATES=${2:-5,20}
PHASE_S=${3:-90}
DRAIN_S=${DRAIN_S:-180}             # chờ tối đa bấy nhiêu giây để xử lý nốt hàng đợi
RUN=${MODEL}_$(date +%m%d_%H%M%S)
DIR=data/bench/runs/$RUN

mkdir -p "$DIR"
echo "{\"model\": \"$MODEL\", \"rates\": \"$RATES\", \"phase_s\": $PHASE_S}" > "$DIR/meta.json"
echo "[run] $RUN"

docker compose exec -d spark-master bash -c \
  "/opt/spark/bin/spark-submit src/bench/stream_job.py --model $MODEL --run-id $RUN > /data/bench/runs/$RUN/job.log 2>&1"

for _ in $(seq 1 120); do [ -f "$DIR/started" ] && break; sleep 2; done
[ -f "$DIR/started" ] || { echo "job không khởi động được, xem $DIR/job.log"; exit 1; }
sleep 5

docker compose exec -T spark-master python3 -m src.bench.producer \
  --run-id "$RUN" --rates "$RATES" --seconds "$PHASE_S"

# chờ job xử lý nốt phần còn trong Kafka: dừng ngay khi batch cuối đã đọc qua offset cuối cùng đã gửi
drained() {
  python - "$DIR" <<'EOF'
import csv, json, sys
d = sys.argv[1]
need = {}
for r in csv.DictReader(open(f"{d}/produced.csv")):
    need[r["partition"]] = max(need.get(r["partition"], -1), int(r["offset"]))
last = {}
for line in open(f"{d}/progress.jsonl"):
    e = json.loads(line)["sources"][0]["endOffset"]
    e = json.loads(e) if isinstance(e, str) else e
    last = next(iter(e.values()))
sys.exit(0 if all(int(last.get(p, 0)) > o for p, o in need.items()) else 1)
EOF
}
for _ in $(seq 1 $((DRAIN_S / 3))); do drained && break; sleep 3; done
touch "$DIR/stop"
for _ in $(seq 1 60); do [ -f "$DIR/done" ] && break; sleep 2; done

docker compose exec -T spark-master python3 -m src.bench.analyze --run-id "$RUN"
