#!/usr/bin/env bash
# Live demo of `beautypipe.watch`: one scenario at a time against a local Kafka + Postgres (docker compose up -d).
#
#   scripts/demo-watch.sh slow-sink   # per-event sink fed twice what it can write  -> slow-sink
#   scripts/demo-watch.sh stuck       # fail-fast consumer meets malformed records  -> stuck-partition
#   scripts/demo-watch.sh skip        # consumer skips malformed records            -> lost-events
#   scripts/demo-watch.sh dlq         # same, but with a dead-letter topic          -> healthy
#
# Each run resets the events tables, takes about 40 seconds, and ends with the verdict.
set -euo pipefail
cd "$(dirname "$0")/.."

# 127.0.0.1 instead of localhost: on macOS localhost tries IPv6 first, which Docker does not serve, and librdkafka logs errors.
export KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-127.0.0.1:9092}

scenario=${1:?usage: $0 slow-sink|stuck|skip|dlq}
case "$scenario" in
  slow-sink) sink=pg-naive   on_bad=dlq  rate=8000 produce_s=25 watch_s=24 extra=() ;;
  stuck)     sink=pg-batched on_bad=fail rate=1000 produce_s=25 watch_s=40 extra=(--bad-rate 0.002) ;;
  skip)      sink=pg-batched on_bad=skip rate=1000 produce_s=15 watch_s=24 extra=(--bad-rate 0.005) ;;
  dlq)       sink=pg-batched on_bad=dlq  rate=1000 produce_s=15 watch_s=24 extra=(--bad-rate 0.005) ;;
  *) echo "unknown scenario: $scenario" >&2; exit 2 ;;
esac

topic="beauty.demo.$scenario.$(date +%s)"
group="demo-$scenario"
python - <<PY
from beautypipe import db, kafkautil
db.init_schema()
db.reset_streaming_tables()
kafkautil.create_topic("$topic")
PY

python -u -m beautypipe.consumer --topic "$topic" --group "$group" --sink "$sink" --on-bad-event "$on_bad" \
  --metrics /tmp/demo-consumer.jsonl > /tmp/demo-consumer.log 2>&1 &
consumer=$!
trap 'kill $consumer 2>/dev/null || true' EXIT
until grep -q READY /tmp/demo-consumer.log; do sleep 0.5; done

python -m beautypipe.producer --topic "$topic" --rate "$rate" --duration "$produce_s" ${extra[@]+"${extra[@]}"} > /tmp/demo-producer.log 2>&1 &
python -m beautypipe.watch --topic "$topic" --group "$group" --duration "$watch_s" --interval 2
