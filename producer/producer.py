
import json
import random
import os
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka.financial-processing.svc.cluster.local:9092"
)

TRANSACTIONS_TOPIC = os.getenv(
    "TRANSACTIONS_TOPIC",
    "financial-transactions"
)

PRODUCER_INTERVAL = float(
    os.getenv("PRODUCER_INTERVAL", "5")
)


def generate_transaction_event():
    transaction_type = random.choice(
        ["DEPOSIT", "WITHDRAWAL"]
    )

    amount = f"{random.uniform(10, 1000):.2f}"

    event_id = f"EVT-{uuid.uuid4().hex}"
    transaction_id = f"TRX-{uuid.uuid4().hex}"

    event = {
        "event_id": event_id,
        "transaction_id": transaction_id,
        "account_id": random.choice(
            ["A0001", "A0002", "A0003", "A0004", "A0005"]
        ),
        "transaction_type": transaction_type,
        "amount": amount,
        "currency": "USD",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "status": "COMPLETED"
    }

    return event


def create_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda event: json.dumps(event).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1
    )


def send_transaction_event(producer, event):
    future = producer.send(
        topic=TRANSACTIONS_TOPIC,
        key=event["account_id"],
        value=event
    )

    metadata = future.get(timeout=10)

    print(
        f"Sent event {event['event_id']} "
        f"for account {event['account_id']} "
        f"to partition {metadata.partition}, "
        f"offset {metadata.offset}",
        flush=True
    )


def main():
    producer = create_kafka_producer()

    print("Financial Transaction Producer started.", flush=True)
    print(f"Kafka servers: {KAFKA_BOOTSTRAP_SERVERS}", flush=True)
    print(f"Topic: {TRANSACTIONS_TOPIC}", flush=True)
    print(f"Event interval: {PRODUCER_INTERVAL} seconds", flush=True)

    event_count = 0

    try:
        while True:
            event = generate_transaction_event()

            send_transaction_event(producer, event)

            event_count += 1

            print(
                f"Total events produced: {event_count}",
                flush=True
            )

            time.sleep(PRODUCER_INTERVAL)

    except KeyboardInterrupt:
        print("Producer stopping...", flush=True)

    finally:
        producer.flush()
        producer.close()
        print("Producer connection closed.", flush=True)


if __name__ == "__main__":
    main()
