#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Flink Streaming Job for Twitter Sentiment Analysis
Real-Time Airline Complaint Alerting
"""

import json
from datetime import datetime
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.common.serialization import SimpleStringSchema


def main():
    """Main Flink streaming application"""

    print("=" * 80)
    print("🚀 Starting Flink Streaming Job: Twitter Sentiment Analyzer")
    print("   Real-Time Airline Complaint Alerting")
    print("=" * 80)

    # Create execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Kafka configuration
    kafka_props = {
        'bootstrap.servers': 'kafka:9092',
        'group.id': 'flink-twitter-consumer',
        'auto.offset.reset': 'earliest'
    }

    # Create Kafka consumer
    kafka_consumer = FlinkKafkaConsumer(
        topics='tweets_topic',
        deserialization_schema=SimpleStringSchema(),
        properties=kafka_props
    )

    kafka_consumer.set_start_from_earliest()

    # Create data stream from Kafka
    stream = env.add_source(kafka_consumer)

    # Alert counter (using list as mutable container)
    alert_counter = [0]

    # Process stream with simple map function
    def process_tweet(json_str):
        try:
            tweet = json.loads(json_str)
            sentiment = tweet.get('airline_sentiment', '').lower()

            # Check if negative sentiment
            if sentiment == 'negative':
                # Increment counter
                alert_counter[0] += 1
                current_count = alert_counter[0]

                airline = tweet.get('airline', 'Unknown')
                text = tweet.get('text', '')
                tweet_id = tweet.get('tweet_id', 'N/A')
                created = tweet.get('tweet_created', 'N/A')

                # Print alert with counter - Clean, separated format
                separator = "=" * 90
                processed_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

                print(f"\n{separator}")
                print(f"🚨 ALERT #{current_count} [{airline}]: {text}")
                print(f"   Tweet ID: {tweet_id}")
                print(f"   Time: {processed_time}")
                print(f"{separator}\n")

            return json_str
        except Exception as e:
            print(f"Error processing tweet: {e}")
            return json_str

    # Apply processing
    stream.map(process_tweet)

    print("\n✅ Flink job configured successfully!")
    print(f"   📥 Consuming from: kafka:9092/tweets_topic")
    print(f"   🚨 Alerting on: Negative sentiment tweets")
    print("\n" + "=" * 80 + "\n")

    # Execute the job
    try:
        env.execute("Twitter Sentiment Stream Processor")
    finally:
        # Print summary when job stops
        print("\n" + "=" * 90)
        print(f"📊 STREAM SUMMARY")
        print(f"   Total Negative Tweet Alerts: {alert_counter[0]}")
        print("=" * 90 + "\n")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"Fatal error in Flink job: {e}")
        import traceback
        traceback.print_exc()
        raise
