#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ ${1:-} == repeats ]]; then
  shift
  exec "${P3_PYTHON:-.venv/bin/python}" -m p3.benchmark_replay repeats "$@"
fi
if [[ $# != 4 || ! $1 =~ ^s3-[a-z0-9-]{1,55}$ || ! $2 =~ ^[1-9][0-9]*$ ||
      ! $3 =~ ^[1-9][0-9]*$ || ! $4 =~ ^(0|[1-9][0-9]*)$ ]]; then
  echo "usage: streaming/run-s3.sh s3-run-id rate measurement-rows warmup-rows" >&2
  exit 2
fi

export S2_RUN_ID="$1" S1_TOPIC_PREFIX="p3.$1"
p3_rate="$2"
p3_rows="$3"
p3_warmup="$4"
p3_total=$((p3_rows + p3_warmup))
p3_timeout=$(((p3_total + p3_rate - 1) / p3_rate + 180))
p3_python="${P3_PYTHON:-.venv/bin/python}"
p3_prepared="${P3_BENCH_PREPARED:-runs/prepared-p2-001}"
p3_candidate="${P3_JOB_JAR:-streaming/target/p3-flink-s1-1.0.0.jar}"
test -f "$p3_candidate"
export S1_EXCHANGE_DIR="$PWD/runs/$S2_RUN_ID"
p3=(docker compose -p "p3-$S2_RUN_ID" -f compose.s1.yaml -f compose.s2.yaml -f compose.s3.yaml)
existing=$("${p3[@]}" ps -aq)
volumes=$(docker volume ls -q --filter "label=com.docker.compose.project=p3-$S2_RUN_ID")
if [[ -n "$existing" || -n "$volumes" ]]; then
  echo 'S3 project already exists. Choose a new run ID.' >&2
  exit 1
fi
build=--build
if [[ ${P3_S3_BUILD:-1} == 0 ]]; then build=--no-build; fi
"$p3_python" -m p3.benchmark_replay prepare --prepared "$p3_prepared" --run-id "$S2_RUN_ID" \
  --rows "$p3_rows" --warmup "$p3_warmup" --out "$S1_EXCHANGE_DIR"
cp "$p3_candidate" "$S1_EXCHANGE_DIR/flink-job.jar"
export P3_JOB_JAR="$S1_EXCHANGE_DIR/flink-job.jar"
export S2_CLICKHOUSE_PASSWORD="${S2_CLICKHOUSE_PASSWORD:-$("$p3_python" -c 'import secrets; print(secrets.token_hex(16))')}"

finish() {
  "${p3[@]}" logs --tail=50 > "$S1_EXCHANGE_DIR/tail.log" 2>&1 || true
  if [[ ${P3_S3_DISPOSABLE:-0} == 1 ]]; then
    "${p3[@]}" down --volumes
  else
    "${p3[@]}" down
  fi
}
trap finish EXIT

docker info --format '{"host_cpu":{{.NCPU}},"host_memory_bytes":{{.MemTotal}}}' > "$S1_EXCHANGE_DIR/host.json"
"${p3[@]}" up -d "$build"
docker inspect --format '{{.Image}}' "$("${p3[@]}" ps -q scorer)" > "$S1_EXCHANGE_DIR/scorer-image.txt"
"${p3[@]}" wait submit
p3_job="$("${p3[@]}" logs submit | awk '/JobID /{print $NF}' | tail -1)"
[[ "$p3_job" =~ ^[a-f0-9]{32}$ ]]
p3_rest() {
  "${p3[@]}" exec -T scorer python -c 'import sys,urllib.request; print(urllib.request.urlopen("http://jobmanager:8081"+sys.argv[1],timeout=5).read().decode())' "$1"
}
p3_ready() {
  "$p3_python" -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(not d["latest"]["completed"])' \
    "$S1_EXCHANGE_DIR/checkpoints-before.json"
}
for _ in $(seq 1 30); do
  p3_rest "/jobs/$p3_job/checkpoints" > "$S1_EXCHANGE_DIR/checkpoints-before.json"
  if p3_ready; then break; fi
  sleep 1
done
p3_ready
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' $("${p3[@]}" ps -q) > "$S1_EXCHANGE_DIR/resources-ready.txt"

"${p3[@]}" exec -T -e S2_CLICKHOUSE_PASSWORD scorer python -m p3.benchmark_replay observe-analytics \
  --url http://clickhouse:8123 --run-id "$S2_RUN_ID" --rows "$p3_total" --seconds "$p3_timeout" \
  --out /tmp/p3-analytics-visible.ndjson > "$S1_EXCHANGE_DIR/observer.log" 2>&1 &
p3_db_pid=$!
"${p3[@]}" exec -T --user 0 jobmanager java -cp '/opt/p3/job.jar:/opt/flink/lib/*' p3.s1.KafkaProbe capture \
  kafka:9092 "$S1_TOPIC_PREFIX" "decisions:$p3_total,diagnostics:0" /exchange/decisions.ndjson "$p3_timeout" &
p3_kafka_pid=$!
"${p3[@]}" exec -T --user 0 jobmanager java -cp '/opt/p3/job.jar:/opt/flink/lib/*' p3.s1.KafkaProbe send \
  kafka:9092 "$S1_TOPIC_PREFIX.transactions" /exchange/input.ndjson /exchange/acks.ndjson "$p3_rate"
wait "$p3_kafka_pid"
wait "$p3_db_pid"
"${p3[@]}" exec -T scorer cat /tmp/p3-analytics-visible.ndjson > "$S1_EXCHANGE_DIR/analytics-visible.ndjson"
p3_rest "/jobs/$p3_job/checkpoints" > "$S1_EXCHANGE_DIR/checkpoints-after.json"
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' $("${p3[@]}" ps -q) > "$S1_EXCHANGE_DIR/resources-drained.txt"
"$p3_python" -m p3.benchmark_replay summarize --cohort "$S1_EXCHANGE_DIR" --acks "$S1_EXCHANGE_DIR/acks.ndjson" \
  --decisions "$S1_EXCHANGE_DIR/decisions.ndjson" --analytics "$S1_EXCHANGE_DIR/analytics-visible.ndjson" \
  --rate "$p3_rate" --out "$S1_EXCHANGE_DIR/report.json"
