# Setup script for Kafka topics in KRaft mode
set -e

echo "Kafka Topic Setup - KRaft Mode"
echo "=================================================================="

KAFKA_BROKER="localhost:9092"

echo "Waiting for Kafka to be ready..."
sleep 5

# Function to create topic
create_topic() {
    local topic_name=$1
    local partitions=$2
    local retention_ms=$3
    
    echo "Creating topic: $topic_name (partitions: $partitions, retention: $retention_ms ms)"
    
    docker exec kafka-kraft /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server $KAFKA_BROKER \
        --create \
        --topic $topic_name \
        --partitions $partitions \
        --replication-factor 1 \
        --config retention.ms=$retention_ms \
        --if-not-exists # Idempotent
}

echo "Creating Kafka topics..."

create_topic "game-events" 8 86400000  # 24 hours retention

create_topic "player-sessions" 4 604800000  # 7 days retention

create_topic "game-performance" 4 86400000  # 24 hours retention

create_topic "player-actions" 4 604800000  # 7 days retention

create_topic "analytics-output" 4 2592000000  # 30 days retention

create_topic "dlq-events" 2 604800000  # 7 days retention

echo "All topics created successfully!"
echo "Listing all topics:"
docker exec kafka-kraft /opt/kafka/bin/kafka-topics.sh --bootstrap-server $KAFKA_BROKER --list

echo "Setup complete! Kafka is ready for event streaming."
