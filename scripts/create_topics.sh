#!/usr/bin/env bash
# Run an approved Kafka CLI against the production cluster with an operator principal.
set -euo pipefail
: "${KAFKA_BOOTSTRAP_SERVERS:?Set broker addresses}"
: "${KAFKA_COMMAND_CONFIG:?Set TLS/SASL kafka-topics command-config file path}"
PARTITIONS="${PARTITIONS:-12}"
RETENTION_MS="${RETENTION_MS:-604800000}"
for topic in stream.events stream.decisions stream.alerts stream.insights stream.dlq; do
  kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
    --command-config "$KAFKA_COMMAND_CONFIG" --create --if-not-exists \
    --topic "$topic" --partitions "$PARTITIONS" --replication-factor 3 \
    --config min.insync.replicas=2 --config retention.ms="$RETENTION_MS" \
    --config cleanup.policy=delete
done
echo "Describe and verify EXISTING topics separately; --if-not-exists never changes settings."
