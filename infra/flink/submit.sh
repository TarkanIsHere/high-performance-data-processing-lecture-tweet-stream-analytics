#!/usr/bin/env bash
set -euo pipefail

apt-get update && apt-get install -y python3 python3-pip python3-dev wget openjdk-11-jdk-headless
ln -sf /usr/bin/python3 /usr/bin/python
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-$(dpkg --print-architecture)
wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.1/flink-connector-kafka-1.17.1.jar
wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.2.3/kafka-clients-3.2.3.jar
pip3 install apache-flink==1.17.1 kafka-python==2.0.2
echo 'Waiting for Flink cluster to be ready...'
sleep 45
echo 'Submitting Flink job to cluster...'
flink run -d -m flink-jobmanager:8081 -py /opt/flink/userjobs/twitter_stream_processor.py
echo 'Flink job submitted successfully!'
echo 'Keeping container alive to view logs...'
tail -f /dev/null
