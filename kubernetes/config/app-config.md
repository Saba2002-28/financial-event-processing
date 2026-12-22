apiVersion: v1
kind: ConfigMap
metadata:
  name: financial-app-config
  namespace: financial-processing
data:
  KAFKA_BOOTSTRAP_SERVERS: "kafka.financial-processing.svc.cluster.local:9092"
  TRANSACTIONS_TOPIC: "financial-transactions"
  DLQ_TOPIC: "financial-transactions-dlq"
  PRODUCER_INTERVAL: "5"
