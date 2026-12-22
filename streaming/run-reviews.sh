#!/usr/bin/env bash
# Isolated S2 review round trip. The output directory and project must be new.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# != 1 || ! $1 =~ ^s2-review-[a-z0-9-]{1,36}$ ]]; then
  echo 'usage: bash streaming/run-reviews.sh s2-review-unique-id' >&2
  exit 2
fi
export S2_RUN_ID=$1 S1_TOPIC_PREFIX="p3.$1"
export S1_EXCHANGE_DIR="$PWD/runs/$S2_RUN_ID"
python_bin="${P3_PYTHON:-.venv/bin/python}"
jar="${P3_JOB_JAR:-$PWD/streaming/target/p3-flink-s1-1.0.0.jar}"
test -s "$jar"
stack=(docker compose -p "p3-$S2_RUN_ID" -f compose.s1.yaml -f compose.s2.yaml)
existing=$("${stack[@]}" ps -aq)
volumes=$(docker volume ls -q --filter "label=com.docker.compose.project=p3-$S2_RUN_ID")
if [[ -n "$existing" || -n "$volumes" ]]; then
  echo 'S2 project already exists. Choose a new run ID.' >&2
  exit 1
fi
mkdir "$S1_EXCHANGE_DIR"
cp "$jar" "$S1_EXCHANGE_DIR/job.jar"
export P3_JOB_JAR="$S1_EXCHANGE_DIR/job.jar"
sample="$S1_EXCHANGE_DIR/sample"
scarff=("$python_bin" -B -m p3.scarff)
"${scarff[@]}" sample --run-id "$S2_RUN_ID" --out "$sample"
rows=$("$python_bin" -c 'import json,sys;print(json.load(open(sys.argv[1]))["rows"])' "$sample/sample.json")
finish() {
  "${stack[@]}" logs --tail 80 > "$S1_EXCHANGE_DIR/stack.log" 2>&1 || true
  "${stack[@]}" down -v
}
trap finish EXIT
"${stack[@]}" up -d --no-build submit
"${stack[@]}" wait submit
probe=("${stack[@]}" exec -T --user 0 jobmanager java -cp '/opt/p3/job.jar:/opt/flink/lib/*' p3.s1.KafkaProbe)
"${probe[@]}" send kafka:9092 "$S1_TOPIC_PREFIX.transactions" /exchange/sample/input.ndjson /exchange/acks.ndjson 50
"${probe[@]}" capture kafka:9092 "$S1_TOPIC_PREFIX" "decisions:$rows,history:$rows,diagnostics:0" /exchange/outcomes.ndjson 180
review=(--sample "$sample" --budget 100 --outcomes "$S1_EXCHANGE_DIR/outcomes.ndjson")
"${scarff[@]}" reviews "${review[@]}" --out "$S1_EXCHANGE_DIR/reviews.ndjson"
"${scarff[@]}" disclose "${review[@]}" --reviews "$S1_EXCHANGE_DIR/reviews.ndjson" --out "$S1_EXCHANGE_DIR/labels"
for source in review-feedback delayed-labels; do
  "${probe[@]}" send kafka:9092 "$S1_TOPIC_PREFIX.$source" "/exchange/labels/$source.ndjson" "/exchange/$source-acks.ndjson" 0
done
feedback=$(wc -l < "$S1_EXCHANGE_DIR/labels/review-feedback.ndjson")
"${probe[@]}" capture kafka:9092 "$S1_TOPIC_PREFIX" "review-feedback:$feedback,delayed-labels:$rows" /exchange/labels.ndjson 120
for cutoff in 114 115; do
  "${scarff[@]}" train --sample "$sample" --captured-labels "$S1_EXCHANGE_DIR/labels.ndjson" \
    --cutoff-day "$cutoff" --out "$S1_EXCHANGE_DIR/shadow-$cutoff"
done
