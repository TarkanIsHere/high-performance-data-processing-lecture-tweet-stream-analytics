#!/bin/bash
set -e

echo "=== Flink TaskManager Setup ==="
echo "Installing Python and dependencies..."

# Install Python + JDK (needed for pemja)
apt-get update -qq
apt-get install -y -qq python3 python3-pip python3-dev wget openjdk-11-jdk-headless > /dev/null 2>&1
ln -sf /usr/bin/python3 /usr/bin/python
export JAVA_HOME="/usr/lib/jvm/java-11-openjdk-$(dpkg --print-architecture)"

# Download Kafka connectors
echo "Downloading Kafka connectors..."
wget -q -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.1/flink-connector-kafka-1.17.1.jar
wget -q -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.2.3/kafka-clients-3.2.3.jar

# Install PyFlink (in background to speed up startup)
echo "Installing PyFlink in background..."
(pip3 install -q apache-flink==1.17.1 2>&1 | tail -1 && echo "✓ PyFlink installed") &

echo "✓ TaskManager setup started!"
echo "Starting Flink TaskManager..."

# Wait a bit for PyFlink to install
sleep 30

# Start TaskManager
/docker-entrypoint.sh taskmanager
