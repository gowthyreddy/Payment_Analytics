#!/bin/bash

set -e

TOPIC_NAME="subscription-events"
BOOTSTRAP_SERVER="localhost:9094"
PARTITIONS=3
REPLICATION_FACTOR=1

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

ok()   { echo -e "${GREEN}[✓]${NC} $1"; }
warn() { echo -e "${YELLOW}[!]${NC} $1"; }
err()  { echo -e "${RED}[✗]${NC} $1"; }

start_kafka() {
    echo "Starting Kafka..."
    docker compose up -d

    echo "Waiting for Kafka to be ready..."
    sleep 10

    until docker compose exec -T kafka kafka-topics.sh --bootstrap-server localhost:9092 --list &>/dev/null; do
        echo "  Waiting for Kafka..."
        sleep 5
    done

    ok "Kafka is ready!"
    ok "Kafka UI available at http://localhost:8080"
}

stop_kafka() {
    echo "Stopping Kafka..."
    docker compose down
    ok "Kafka stopped"
}

create_topic() {
    echo "Creating topic: $TOPIC_NAME"

    docker compose exec -T kafka kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --create \
        --topic "$TOPIC_NAME" \
        --partitions "$PARTITIONS" \
        --replication-factor "$REPLICATION_FACTOR" \
        --if-not-exists

    ok "Topic '$TOPIC_NAME' created with $PARTITIONS partitions"
}

delete_topic() {
    echo "Deleting topic: $TOPIC_NAME"

    docker compose exec -T kafka kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --delete \
        --topic "$TOPIC_NAME" \
        2>/dev/null || true

    ok "Topic '$TOPIC_NAME' deleted"
}

list_topics() {
    docker compose exec -T kafka kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --list
}

describe_topic() {
    docker compose exec -T kafka kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --describe \
        --topic "$TOPIC_NAME"
}

consume_events() {
    echo "Consuming from $TOPIC_NAME (Ctrl+C to stop)..."
    docker compose exec -T kafka kafka-console-consumer.sh \
        --bootstrap-server localhost:9092 \
        --topic "$TOPIC_NAME" \
        --from-beginning
}

consume_latest() {
    echo "Consuming latest from $TOPIC_NAME (Ctrl+C to stop)..."
    docker compose exec -T kafka kafka-console-consumer.sh \
        --bootstrap-server localhost:9092 \
        --topic "$TOPIC_NAME"
}

get_offsets() {
    docker compose exec -T kafka kafka-get-offsets.sh \
        --bootstrap-server localhost:9092 \
        --topic "$TOPIC_NAME"
}

reset_environment() {
    echo "Resetting Kafka environment..."
    docker compose down -v
    ok "Kafka data volumes removed"
}

show_status() {
    if docker compose ps | grep -q "kafka.*running"; then
        ok "Kafka is running"
        echo ""
        list_topics
        echo ""
        describe_topic 2>/dev/null || warn "Topic not yet created"
        echo ""
        get_offsets 2>/dev/null || true
    else
        warn "Kafka is not running"
    fi
}

show_help() {
    echo "Usage: $0 <command>"
    echo ""
    echo "Commands:"
    echo "  start           Start Kafka"
    echo "  stop            Stop Kafka"
    echo "  create-topic    Create the subscription-events topic"
    echo "  delete-topic    Delete the subscription-events topic"
    echo "  list-topics     List all topics"
    echo "  describe        Describe the subscription-events topic"
    echo "  consume         Consume all messages from beginning"
    echo "  consume-latest  Consume only new messages"
    echo "  offsets         Show current offsets"
    echo "  status          Show Kafka status"
    echo "  reset           Stop Kafka and delete all data"
}

cd "$(dirname "$0")"

case "${1:-help}" in
    start)          start_kafka ;;
    stop)           stop_kafka ;;
    create-topic)   create_topic ;;
    delete-topic)   delete_topic ;;
    list-topics|list) list_topics ;;
    describe)       describe_topic ;;
    consume)        consume_events ;;
    consume-latest|tail) consume_latest ;;
    offsets)        get_offsets ;;
    status)         show_status ;;
    reset)          reset_environment ;;
    help|--help|-h) show_help ;;
    *)
        err "Unknown command: $1"
        echo ""
        show_help
        exit 1
        ;;
esac
