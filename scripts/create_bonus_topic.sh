
#!/bin/bash

set -e

NAMESPACE="financial-processing"
BROKER_POD="kafka-bonus-0"
BOOTSTRAP_SERVER="localhost:9092"
TOPIC="financial-transactions-bonus"

echo "Creating replicated Kafka topic: $TOPIC"

kubectl exec -n "$NAMESPACE" "$BROKER_POD" -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --create \
  --topic "$TOPIC" \
  --partitions 3 \
  --replication-factor 3 \
  --config min.insync.replicas=2

echo "Verifying topic configuration..."

kubectl exec -n "$NAMESPACE" "$BROKER_POD" -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --describe \
  --topic "$TOPIC"

echo "Topic creation and verification completed."

