
import json
import os

from datetime import datetime, timezone
from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka.financial-processing.svc.cluster.local:9092"
).split(",")

DLQ_TOPIC = os.getenv("DLQ_TOPIC", "financial-transactions-dlq")


def create_dlq_producer():
    """
    Create a Kafka producer for publishing failed events.
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5
    )


def send_to_dlq(
    producer,
    original_message,
    consumer_group,
    error,
    retry_count=0
):
    """
    Publish a failed Kafka message to the DLQ.

    Wait for Kafka acknowledgement before returning successfully.
    """

    try:
        original_event = json.loads(
            original_message.value.decode("utf-8")
        )
    except (json.JSONDecodeError, UnicodeDecodeError):
        original_event = None

    dlq_record = {
        "original_topic": original_message.topic,
        "original_partition": original_message.partition,
        "original_offset": original_message.offset,
        "original_key": (
            original_message.key.decode("utf-8")
            if original_message.key is not None
            else None
        ),
        "original_payload": (
            original_message.value.decode("utf-8", errors="replace")
        ),
        "original_event": original_event,
        "consumer_group": consumer_group,
        "error": str(error),
        "retry_count": retry_count,
        "failed_at": datetime.now(timezone.utc).isoformat()
    }

    account_id = (
        original_event.get("account_id")
        if isinstance(original_event, dict)
        else None
    )

    dlq_key = account_id or "unknown"

    future = producer.send(
        DLQ_TOPIC,
        key=dlq_key,
        value=dlq_record
    )

    metadata = future.get(timeout=10)

    print(
        f"Event sent to DLQ successfully: "
        f"topic={metadata.topic}, "
        f"partition={metadata.partition}, "
        f"offset={metadata.offset}"
    )

    return True
