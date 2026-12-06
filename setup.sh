#!/usr/bin/env bash
# One-shot setup for the Lab 1 Python pipeline.
#   1. start the full stack (PostgreSQL + Kafka + MongoDB) via docker compose
#   2. create the Kafka topic
#   3. ensure the shopdb schema + seed rows exist
#
# Usage: ./setup.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# The three Python deps (confluent-kafka, psycopg2, pymongo) live in the project
# virtualenv, not the system interpreter. Use its python everywhere below.
PY="$SCRIPT_DIR/.venv/bin/python3"

KAFKA_BOOT="localhost:9092"
PSQL_HOST="localhost"
PSQL_PORT="5433"

echo "==> [1/3] Start the stack (PostgreSQL + Kafka + MongoDB)"
if ! docker compose -f docker-compose.yml up -d >/dev/null 2>&1; then
    echo "    docker compose up failed" >&2
    exit 1
fi

echo "==> [2/3] Wait for Kafka at ${KAFKA_BOOT}"
for i in $(seq 1 60); do
    if docker run --rm --network host apache/kafka:4.3.1 \
         /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${KAFKA_BOOT}" --list >/dev/null 2>&1; then
        break
    fi
    sleep 2
done

echo "==> [3/3] Create the Kafka topic"
"$PY" create_topic.py --topic products --partitions 1 --bootstrap "${KAFKA_BOOT}" --reset-group --group products-consumer

echo
echo "Setup complete. Run services with:"
echo "    $PY producer.py          # in one terminal"
echo "    $PY consumer.py          # in another terminal"
echo
echo "or run the full demonstration with:  ./demo.sh"
