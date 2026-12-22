#!/usr/bin/env python3
"""
Kafka Producer for Twitter Sentiment Data
Reads Tweets.csv and simulates real-time streaming by publishing to Kafka
"""

import csv
import json
import time
import random
import os
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

def create_producer(bootstrap_servers, max_retries=10, retry_delay=5):
    """Create Kafka producer with retry logic"""
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3,
                max_in_flight_requests_per_connection=1
            )
            print(f"Successfully connected to Kafka at {bootstrap_servers}")
            return producer
        except NoBrokersAvailable:
            print(f"Attempt {attempt + 1}/{max_retries}: Waiting for Kafka to be ready...")
            time.sleep(retry_delay)

    raise Exception(f"Failed to connect to Kafka after {max_retries} attempts")

def read_and_publish_tweets(producer, tweets_file, topic_name='tweets_topic'):
    """
    Read tweets from CSV and publish to Kafka topic
    Simulates real-time streaming with random delays
    """
    print(f"\nReading tweets from: {tweets_file}")
    print(f"Publishing to Kafka topic: {topic_name}\n")

    tweet_count = 0
    error_count = 0

    try:
        with open(tweets_file, 'r', encoding='utf-8') as csvfile:
            reader = csv.DictReader(csvfile)

            for row in reader:
                try:
                    # Extract relevant fields for streaming
                    tweet_data = {
                        'tweet_id': row.get('tweet_id', ''),
                        'airline_sentiment': row.get('airline_sentiment', ''),
                        'airline': row.get('airline', ''),
                        'retweet_count': int(row.get('retweet_count', 0)),
                        'text': row.get('text', ''),
                        'tweet_created': row.get('tweet_created', '')
                    }

                    # Publish to Kafka
                    producer.send(topic_name, value=tweet_data)
                    tweet_count += 1

                    # Print progress every 100 tweets
                    if tweet_count % 100 == 0:
                        print(f"Published {tweet_count} tweets... (Latest: {tweet_data['airline']} - {tweet_data['airline_sentiment']})")

                    # Simulate real-time streaming with random delay (50-200ms)
                    time.sleep(random.uniform(0.05, 0.2))

                except ValueError as e:
                    error_count += 1
                    print(f"Error parsing row {tweet_count + error_count}: {e}")
                    continue
                except Exception as e:
                    error_count += 1
                    print(f"Error sending tweet {tweet_count + error_count}: {e}")
                    continue

        # Ensure all messages are sent
        producer.flush()

        print(f"\nStreaming complete!")
        print(f"   Total tweets published: {tweet_count}")
        print(f"   Errors encountered: {error_count}")

    except FileNotFoundError:
        print(f"Error: File not found: {tweets_file}")
        raise
    except Exception as e:
        print(f"Unexpected error: {e}")
        raise
    finally:
        producer.close()

def main():
    """Main function"""
    # Get configuration from environment variables
    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    tweets_file = os.getenv('TWEETS_FILE', '/app/Tweets.csv')
    topic_name = 'tweets_topic'

    print("=" * 70)
    print("Kafka Producer - Twitter Sentiment Streaming Simulator")
    print("=" * 70)
    print(f"Kafka Bootstrap Servers: {bootstrap_servers}")
    print(f"Tweets Data File: {tweets_file}")
    print(f"Target Topic: {topic_name}")
    print("=" * 70)

    # Create producer
    producer = create_producer(bootstrap_servers)

    # Read and publish tweets
    read_and_publish_tweets(producer, tweets_file, topic_name)

if __name__ == "__main__":
    main()
