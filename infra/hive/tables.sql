-- ============================================================================
-- Hive external tables
-- ============================================================================

-- 1. RAW DATA TABLE (Source for Batch Processing)
-- Points to the original Tweets.csv file in HDFS
-- ============================================================================

DROP TABLE IF EXISTS tweets_raw_csv;

CREATE EXTERNAL TABLE IF NOT EXISTS tweets_raw_csv (
    tweet_id STRING,
    airline_sentiment STRING,
    airline_sentiment_confidence DOUBLE,
    negativereason STRING,
    negativereason_confidence DOUBLE,
    airline STRING,
    airline_sentiment_gold STRING,
    name STRING,
    negativereason_gold STRING,
    retweet_count INT,
    text STRING,
    tweet_coord STRING,
    tweet_created STRING,
    tweet_location STRING,
    user_timezone STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
   "separatorChar" = ',',
   "quoteChar"     = '"',
   "escapeChar"    = '\\'
)
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/project/raw/'
TBLPROPERTIES ("skip.header.line.count"="1");

-- ============================================================================
-- 2. RESERVED STREAM TABLE
-- The current Flink job emits alerts to the logs only.
-- ============================================================================

DROP TABLE IF EXISTS tweets_stream_avro;

CREATE EXTERNAL TABLE IF NOT EXISTS tweets_stream_avro (
    tweet_id STRING,
    airline_sentiment STRING,
    airline STRING,
    retweet_count INT,
    text STRING,
    tweet_created STRING,
    processed_timestamp STRING
)
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/project/streamed_tweets_avro/';

-- ============================================================================
-- 3. BATCH RESULTS TABLE (Written by Spark)
-- Stores aggregated sentiment analysis results
-- ============================================================================

DROP TABLE IF EXISTS batch_airline_sentiment;

CREATE EXTERNAL TABLE IF NOT EXISTS batch_airline_sentiment (
    airline STRING,
    total_tweets BIGINT,
    positive_count BIGINT,
    negative_count BIGINT,
    neutral_count BIGINT,
    negative_ratio DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/project/batch_results_parquet/';

-- ============================================================================
-- Verification Queries
-- ============================================================================

-- Verify raw data
SELECT 'Raw CSV Data Count' as table_name, COUNT(*) as record_count FROM tweets_raw_csv;
