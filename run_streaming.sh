#!/bin/bash

# Helper script to run Spark Streaming job locally
# This shows you how to submit jobs to the Spark cluster

set -e

echo "🚀 Netflix Games Analytics - Spark Streaming Job Submission"
echo "============================================================"

# Check if Spark cluster is running
if ! docker ps | grep -q spark-master; then
    echo "❌ Spark cluster not running!"
    echo "   Start with: docker-compose up -d"
    exit 1
fi

echo "✅ Spark cluster is running"
echo ""

# Wait for Kafka to be ready
echo "⏳ Waiting for Kafka to be ready..."
until docker exec kafka-kraft /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1; do
    sleep 2
done
echo "✅ Kafka is ready"
echo ""

# Install Python dependencies in the Spark containers
echo "📦 Installing Python dependencies in Spark containers..."
docker exec -u root spark-master pip install kafka-python --quiet
docker exec -u root spark-worker pip install kafka-python --quiet

echo "✅ Dependencies installed"
echo ""

# Copy the script to Spark master
echo "📁 Copying streaming script to Spark master..."
docker cp scripts/streaming_analytics.py spark-master:/opt/spark-apps/

echo "✅ Script copied"
echo ""

# Submit the job
echo "🎯 Submitting Spark Streaming job..."
echo "============================================================"
echo ""

docker exec -u root spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    --conf spark.executor.memory=2g \
    --conf spark.executor.cores=2 \
    --conf spark.sql.shuffle.partitions=8 \
    --conf spark.streaming.kafka.consumer.cache.enabled=false \
    /opt/spark-apps/streaming_analytics.py

echo ""
echo "✅ Job submitted successfully!"
echo ""
echo "📊 Monitor your job at:"
echo "   Spark UI: http://localhost:8080"
echo "   Spark Master Logs: docker logs -f spark-master"
echo ""
echo "⏹️  To stop: Press Ctrl+C"
