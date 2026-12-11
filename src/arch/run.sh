#!/usr/bin/env bash
# Chạy 1 lượt so sánh: bash src/arch/run.sh <kappa|lambda|lambda2|serving> <nb|lr|svm> [giây mỗi pha]
# Pha: warmup 50/s 15 s, rồi 100 / 300 / 500 review/s. 5% message bị gửi trùng.
# (Nên chạy từ một bản sao của file này: bash đọc script dần dần, sửa file khi đang chạy dễ làm hỏng lượt.)
set -e
export MSYS_NO_PATHCONV=1
ARCH=$1; MODEL=$2; SECS=${3:-60}; READER=${4:-}; VIEWERS=${5:-1}   # READER=stream|serving: giả lập dashboard
RUN=${ARCH}_${MODEL}_$(date +%m%d_%H%M%S)${READER:+_v$VIEWERS}
DIR=data/bench/arch/$RUN
mkdir -p "$DIR"
X="docker compose exec -T spark-master"

$X bash -c "rm -rf /tmp/arch_*"
docker compose exec -d spark-master bash -c \
  "cd /opt/app && /opt/spark/bin/spark-submit src/arch/job.py --arch $ARCH --model $MODEL --run $RUN > /data/bench/arch/$RUN/job.log 2>&1"
if [ "$ARCH" = "lambda2" ]; then                  # batch layer: cụm Spark riêng (container spark-batch)
  docker compose exec -d spark-batch bash -c     "cd /opt/app && /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g src/arch/batch_job.py --run $RUN --model $MODEL > /data/bench/arch/$RUN/batch.log 2>&1"
fi
echo "[$RUN] chờ Spark..."
for i in $(seq 1 120); do $X test -f /tmp/arch_ready && break; sleep 2; done
$X test -f /tmp/arch_ready || { echo "job không lên"; tail -30 "$DIR/job.log"; exit 1; }

cpu() { echo "$($X awk '/usage_usec/{print $2}' /sys/fs/cgroup/cpu.stat) $(docker compose exec -T spark-worker awk '/usage_usec/{print $2}' /sys/fs/cgroup/cpu.stat)"; }
echo "phase,rate,seconds,sent,dups,wall_s,cpu_master_s,cpu_worker_s,t0,t1" > "$DIR/phases.csv"
if [ -n "$READER" ]; then
  docker compose exec -d spark-master bash -c \
    "cd /opt/app && python3 -m src.arch.reader --run $RUN --mode $READER --viewers $VIEWERS --model $MODEL > /data/bench/arch/$RUN/reader.log 2>&1"
fi
START=0; TOTAL=0
for P in warmup:50:15 r100:100:$SECS r300:300:$SECS r500:500:$SECS; do
  IFS=: read NAME RATE S <<< "$P"
  read M0 W0 <<< "$(cpu)"; T0=$(date +%s.%N); C0=$($X date +%s.%N)
  OUT=$($X python3 -m src.arch.producer --rate $RATE --seconds $S --phase $NAME --start $START)
  C1=$($X date +%s.%N); read M1 W1 <<< "$(cpu)"; T1=$(date +%s.%N)
  echo "[$RUN] $OUT"
  read SENT DUPS NEXT <<< "$(echo "$OUT" | python -c "import sys,json;d=json.load(sys.stdin);print(d['sent'],d['dups'],d['next'])")"
  START=$NEXT; TOTAL=$((TOTAL + SENT + DUPS))
  python -c "print('$NAME,$RATE,$S,$SENT,$DUPS,%.1f,%.2f,%.2f,$C0,$C1' % ($T1-$T0, ($M1-$M0)/1e6, ($W1-$W0)/1e6))" >> "$DIR/phases.csv"
done

$X touch /tmp/arch_reader_stop
echo "[$RUN] đã gửi $TOTAL message, chờ xử lý hết..."
for i in $(seq 1 120); do
  DONE=$(docker compose exec -T postgres psql -U tiki -d tiki -tAc "SELECT coalesce(sum(n_rows),0) FROM arch_batches WHERE run_id='$RUN'")
  [ "$DONE" -ge "$TOTAL" ] && break; sleep 2
done
echo "[$RUN] đã xử lý $DONE / $TOTAL"
$X touch /tmp/arch_final                        # Lambda: chạy batch layer lần cuối
for i in $(seq 1 120); do $X test -f /tmp/arch_final_done && break; sleep 2; done
sleep 7                                          # chờ thêm 1 lần chụp dashboard
$X touch /tmp/arch_stop
for i in $(seq 1 60); do $X test -f /tmp/arch_done && break; sleep 2; done
$X python3 -m src.arch.analyze --run $RUN
