#!/bin/bash
# =============================================================================
# create_topics.sh
# Creates the 4 retail event topics required by Stream Lake.
# Mounted into the Kafka container at /etc/kafka/scripts/create_topics.sh
# Run via: make topics
# =============================================================================

set -euo pipefail

BOOTSTRAP_SERVER="localhost:29092"
TOPIC_PREFIX="${KAFKA_TOPIC_PREFIX:-retail}"
PARTITIONS=3
REPLICATION_FACTOR=1
RETENTION_MS=86400000  # 24 hours

TOPICS=(
  "${TOPIC_PREFIX}.orders"
  "${TOPIC_PREFIX}.payments"
  "${TOPIC_PREFIX}.shipments"
  "${TOPIC_PREFIX}.returns"
)

echo "Waiting for Kafka to be ready at ${BOOTSTRAP_SERVER}..."
until kafka-broker-api-versions --bootstrap-server "${BOOTSTRAP_SERVER}" > /dev/null 2>&1; do
  echo "  Kafka not ready yet, retrying in 3s..."
  sleep 3
done
echo "Kafka is ready."

for TOPIC in "${TOPICS[@]}"; do
  echo "  Creating topic '${TOPIC}' (--if-not-exists)..."
  kafka-topics --create \
    --if-not-exists \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --topic "${TOPIC}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION_FACTOR}" \
    --config retention.ms="${RETENTION_MS}" \
    --config segment.bytes=536870912 \
    --config cleanup.policy=delete
done

echo ""
echo "All topics ready:"
kafka-topics --list --bootstrap-server "${BOOTSTRAP_SERVER}" | grep "^${TOPIC_PREFIX}\." | sort
