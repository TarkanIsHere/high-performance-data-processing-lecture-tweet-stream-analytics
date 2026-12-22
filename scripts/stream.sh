#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ! -f local-only/Tweets.csv || ! -s local-only/Tweets.csv ]]; then
  echo "Place Tweets.csv in local-only/ before starting the producer." >&2
  exit 1
fi

docker compose up -d zookeeper kafka
topics() {
  docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 "$@"
}
for attempt in {1..30}; do
  if topics --list >/dev/null 2>&1; then
    break
  fi
  if [[ $attempt == 30 ]]; then
    echo 'Kafka is unavailable. Check docker compose logs kafka' >&2
    exit 1
  fi
  sleep 3
done
topics --create --if-not-exists --topic tweets_topic --partitions 1 --replication-factor 1
docker compose up -d flink-jobmanager flink-taskmanager kafka-producer flink-job-submitter
echo "Check job submission with docker compose logs -f flink-job-submitter"
echo "Flink dashboard: http://localhost:8083"
