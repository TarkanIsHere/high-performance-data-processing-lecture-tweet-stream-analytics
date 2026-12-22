# Airline Sentiment Pipeline

**Data engineering** · Python · Spark · Kafka · Flink · Hive · HDFS

[Türkçe](docs/README.tr.md) · [Source code](src/) · [Run the pipeline](#run-the-pipeline)

Which airline received the most negative tweets, and which had the highest share of negative feedback? In this sample of **14,640 tweets**, United received the most negative tweets (2,633). US Airways had the highest negative share (77.69%).

![Negative, neutral and positive shares for six airlines, sorted by negative share](docs/sentiment.svg)

The chart uses the existing labels in [Twitter US Airline Sentiment](https://www.kaggle.com/datasets/crowdflower/twitter-airline-sentiment). The percentages describe the tweets in this dataset, not passenger satisfaction across all flights.

## Two ways to process the same data

| Component | What it does | Where to see the result |
| --- | --- | --- |
| [Spark batch job](src/batch/batch_sentiment_analysis.py) | Groups historical tweets by airline and divides negative counts by total counts. | Parquet files on HDFS, queried through Hive |
| [Kafka producer](src/producer/producer.py) | Replays CSV rows as JSON events at 50–200 ms intervals. | Kafka topic `tweets_topic` |
| [Flink stream processor](src/streaming/twitter_stream_processor.py) | Emits an alert for each event labeled `negative`. | Flink TaskManager logs |

```mermaid
flowchart LR
    CSV["Tweets.csv"] --> H["HDFS / Hive"] --> S["Spark"] --> P["Parquet"] --> Q["Hive SQL"]
    CSV --> K["Kafka producer"] --> T["tweets_topic"] --> F["Flink"] --> A["Alerts"]
```

## Run the pipeline

Download the [dataset](https://www.kaggle.com/datasets/crowdflower/twitter-airline-sentiment) and extract `Tweets.csv` to `local-only/Tweets.csv` at the repository root. Create the directory with `mkdir -p local-only` if needed. No Twitter account or API key is required.

**Quick check with Python 3.** Run `python3 scripts/summary.py` to reproduce the chart values using the standard library. This reads the CSV directly and prints only aggregate counts.

**Full pipeline.** Use Bash and Docker with Compose v2 or newer. Run from the repository root. Flink downloads dependencies on first start.

```bash
docker compose config --quiet
./scripts/batch.sh
```

The batch script starts Hadoop, Hive and Spark, loads the CSV and replaces the previous results. You can query the [external table](infra/hive/tables.sql) after the job finishes.

```bash
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000 -e '
  SELECT airline, total_tweets, negative_count, ROUND(100 * negative_ratio, 2) AS negative_pct
  FROM batch_airline_sentiment
  ORDER BY negative_ratio DESC;'
```

Start the stream and wait for the job to appear as **RUNNING** in the [Flink dashboard](http://localhost:8083). Then follow the alerts.

```bash
./scripts/stream.sh
./scripts/alerts.sh
```

The producer stops at the end of the CSV. Replaying the file can duplicate events in an existing topic. The current Flink job writes alerts to logs only. Keep those logs private because they contain tweet text and IDs.

Press Ctrl+C to leave the log viewer. Run `docker compose down` to stop the stack. HDFS files stay in `local-only/hdfs/`.

## Project layout

| Path | Contents |
| --- | --- |
| [src/](src/) | Batch analysis, event producer and stream processing |
| [infra/](infra/) | Hadoop settings, Hive definitions and Flink startup scripts |
| [scripts/](scripts/) | Local summary, batch run, stream startup and alert viewer |
| [compose.yaml](compose.yaml) | Services and loopback ports for local development |

The [Spark master](http://localhost:8080) and [HDFS NameNode](http://localhost:50070) show job and storage status. For a delayed stream startup, check `docker compose logs flink-job-submitter flink-taskmanager`. Some tweets span multiple lines, so line-based Hive imports can differ from the CSV summary.

Keep datasets and private documents under `local-only/`. After cloning, run `git config --local core.hooksPath .githooks` to enable the [staged file check](.githooks/pre-commit).

The Docker setup builds on [Big Data Europe’s Hadoop/Spark Workbench](https://github.com/big-data-europe/docker-hadoop-spark-workbench).
