#!/bin/bash
set -e

echo "=== Flink JobManager Setup ==="
echo "Installing Python and dependencies..."

# Install Python
apt-get update -qq
apt-get install -y -qq python3 python3-pip wget > /dev/null 2>&1
ln -sf /usr/bin/python3 /usr/bin/python

echo "Downloading Kafka connectors..."
# Download Kafka connectors
wget -q -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.1/flink-connector-kafka-1.17.1.jar
wget -q -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.2.3/kafka-clients-3.2.3.jar

echo "✓ JobManager setup complete!"
echo "Starting Flink JobManager..."

# Start JobManager
/docker-entrypoint.sh jobmanager
