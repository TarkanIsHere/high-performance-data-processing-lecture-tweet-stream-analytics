#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ! -f local-only/Tweets.csv || ! -s local-only/Tweets.csv ]]; then
  echo "Place Tweets.csv in local-only/ before starting the batch job." >&2
  exit 1
fi

docker compose up -d namenode datanode hive-metastore-postgresql hive-metastore \
  hive-server spark-master spark-worker

echo "Waiting for HDFS and Hive..."
for attempt in {1..60}; do
  if docker compose exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes ([1-9]' &&
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000 -e 'SELECT 1;' >/dev/null 2>&1; then
    break
  fi
  if [[ $attempt == 60 ]]; then
    echo "Check docker compose logs namenode datanode hive-server" >&2
    exit 1
  fi
  sleep 5
done

docker compose exec -T namenode hadoop fs -mkdir -p /project/raw \
  /project/batch_results_parquet /project/streamed_tweets_avro /flink-checkpoints
docker compose cp local-only/Tweets.csv namenode:/tmp/Tweets.csv
docker compose exec -T namenode hadoop fs -put -f /tmp/Tweets.csv /project/raw/
docker compose cp infra/hive/tables.sql hive-server:/tmp/tables.sql
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/tables.sql
docker compose cp src/batch/batch_sentiment_analysis.py spark-master:/tmp/
docker compose exec -T spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --driver-memory 1g --executor-memory 1g \
  --conf spark.sql.catalogImplementation=hive /tmp/batch_sentiment_analysis.py
