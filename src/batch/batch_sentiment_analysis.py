#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Twitter sentiment analysis
Spark Job for Historical Sentiment Analysis by Airline

This job:
1. Reads data from tweets_raw_csv Hive table
2. Performs aggregation by airline and sentiment
3. Calculates negative ratio for each airline
4. Writes results to batch_airline_sentiment Hive table in Parquet format
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, round as spark_round
import sys

def create_spark_session():
    """Create Spark session with Hive support"""
    spark = SparkSession.builder \
        .appName("Twitter Sentiment Batch Analysis") \
        .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
        .config("hive.metastore.uris", "thrift://hive-metastore:9083") \
        .enableHiveSupport() \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_raw_tweets(spark):
    """Read raw tweets from Hive table"""
    df = spark.sql("SELECT * FROM tweets_raw_csv")

    # Filter out null values and header rows
    df = df.filter(
        (col("airline").isNotNull()) &
        (col("airline") != "airline") &
        (col("airline") != "")
    )

    return df


def perform_sentiment_aggregation(df):
    """
    Aggregate sentiment data by airline
    Calculate: total_tweets, positive_count, negative_count, neutral_count, negative_ratio
    """
    # Group by airline and calculate sentiment counts
    aggregated = df.groupBy("airline").agg(
        count("*").alias("total_tweets"),
        count(when(col("airline_sentiment") == "positive", 1)).alias("positive_count"),
        count(when(col("airline_sentiment") == "negative", 1)).alias("negative_count"),
        count(when(col("airline_sentiment") == "neutral", 1)).alias("neutral_count")
    )

    # Calculate negative ratio
    aggregated = aggregated.withColumn(
        "negative_ratio",
        spark_round(col("negative_count") / col("total_tweets"), 16)
    )

    # Sort by negative ratio descending
    aggregated = aggregated.orderBy(col("negative_ratio").desc())

    return aggregated


def write_to_hive(df, spark):
    """Write aggregated results to Hive table in Parquet format"""
    # HDFS path for Parquet files
    output_path = "hdfs://namenode:8020/project/batch_results_parquet"

    try:
        # Write as Parquet (overwrite mode)
        df.write \
            .mode("overwrite") \
            .parquet(output_path)

        # Refresh Hive table to pick up new data
        spark.sql("REFRESH TABLE batch_airline_sentiment")

        # Display results
        print("\n" + "=" * 80)
        print("BATCH PROCESSING RESULTS")
        print("=" * 80 + "\n")

        verification = spark.sql("SELECT * FROM batch_airline_sentiment ORDER BY negative_ratio DESC")
        verification.show(truncate=False)

    except Exception as e:
        print("Error writing to Hive: {}".format(e))
        raise


def generate_insights(df):
    """Generate insights from aggregated data"""
    print("\n" + "=" * 80)
    print("KEY INSIGHTS")
    print("=" * 80)

    # Convert to pandas for easier analysis
    pandas_df = df.toPandas()

    total_tweets = pandas_df['total_tweets'].sum()
    total_negative = pandas_df['negative_count'].sum()
    total_positive = pandas_df['positive_count'].sum()
    total_neutral = pandas_df['neutral_count'].sum()

    print("\nOverall Statistics:")
    print("   Total Tweets Analyzed: {:,}".format(total_tweets))
    print("   Negative Tweets: {:,} ({:.1f}%)".format(total_negative, total_negative/total_tweets*100))
    print("   Positive Tweets: {:,} ({:.1f}%)".format(total_positive, total_positive/total_tweets*100))
    print("   Neutral Tweets: {:,} ({:.1f}%)".format(total_neutral, total_neutral/total_tweets*100))

    print("\nBest Performing Airline (Lowest Negative Ratio):")
    best = pandas_df.loc[pandas_df['negative_ratio'].idxmin()]
    print("   {}: {:.1%} negative".format(best['airline'], best['negative_ratio']))

    print("\nWorst Performing Airline (Highest Negative Ratio):")
    worst = pandas_df.loc[pandas_df['negative_ratio'].idxmax()]
    print("   {}: {:.1%} negative".format(worst['airline'], worst['negative_ratio']))

    print("\nAirlines Ranked by Negative Sentiment:")
    for idx, row in pandas_df.iterrows():
        print("   {}. {:<20} - {:.1%} negative ({:,}/{:,} tweets)".format(
            idx+1, row['airline'], row['negative_ratio'],
            row['negative_count'], row['total_tweets']))


def main():
    """Main execution function"""
    try:
        # Create Spark session
        spark = create_spark_session()

        # Step 1: Read raw tweets from Hive
        raw_tweets = read_raw_tweets(spark)

        # Step 2: Perform sentiment aggregation
        aggregated_results = perform_sentiment_aggregation(raw_tweets)

        # Step 3: Write results to Hive table and display
        write_to_hive(aggregated_results, spark)

        # Stop Spark session
        spark.stop()

        return 0

    except Exception as e:
        print("\nERROR: Batch processing failed!")
        print("   {}".format(str(e)))
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    exit_code = main()
    sys.exit(exit_code)
