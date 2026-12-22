
import json
import time
import os

from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata

from consumers.analytics.processor import process_transaction
from consumers.common.dlq import create_dlq_producer, send_to_dlq
from database.database import save_analytics_result


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka.financial-processing.svc.cluster.local:9092"
).split(",")

TOPIC = os.getenv("TRANSACTIONS_TOPIC", "financial-transactions")
CONSUMER_GROUP = "analytics-group"

MAX_ATTEMPTS = 3
RETRY_DELAY = 2


def create_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=1
    )


def commit_message(consumer, message):
    """
    Commit only the offset of the message that was processed.
    """
    topic_partition = TopicPartition(
        message.topic,
        message.partition
    )

    consumer.commit(
        offsets={
            topic_partition: OffsetAndMetadata(
                message.offset + 1,
                "",
                -1
            )
        }
    )

    print(f"Kafka offset committed: {message.offset}")


def main():
    consumer = create_consumer()
    dlq_producer = create_dlq_producer()

    print("Financial Analytics Consumer started.")
    print(f"Listening to topic: {TOPIC}")
    print(f"Consumer group: {CONSUMER_GROUP}")

    try:
        for message in consumer:

            # Step 1: Parse the original message.
            try:
                event = json.loads(message.value.decode("utf-8"))

            except (json.JSONDecodeError, UnicodeDecodeError) as error:
                print(f"Invalid JSON received: {error}")

                send_to_dlq(
                    dlq_producer,
                    message,
                    CONSUMER_GROUP,
                    error,
                    retry_count=0
                )

                commit_message(consumer, message)
                continue

            # Step 2: Process the event and save its result.
            for attempt in range(1, MAX_ATTEMPTS + 1):

                try:
                    result = process_transaction(event)

                    saved = save_analytics_result(result)

                    if saved:
                        print(
                            f"Analytics result saved: "
                            f"{event['event_id']}"
                        )
                        print(result)

                    else:
                        print(
                            f"Duplicate event skipped: "
                            f"{event['event_id']}"
                        )

                    # Database operation succeeded.
                    commit_message(consumer, message)
                    break

                except ValueError as error:
                    # Permanent validation error: no retry.
                    print(f"Invalid transaction: {error}")

                    send_to_dlq(
                        dlq_producer,
                        message,
                        CONSUMER_GROUP,
                        error,
                        retry_count=0
                    )

                    commit_message(consumer, message)
                    break

                except Exception as error:
                    # Temporary processing/database failure.
                    print(
                        f"Attempt {attempt}/{MAX_ATTEMPTS} failed "
                        f"for message offset {message.offset}: {error}"
                    )

                    if attempt < MAX_ATTEMPTS:
                        print(f"Retrying in {RETRY_DELAY} seconds...")
                        time.sleep(RETRY_DELAY)

                    else:
                        print("Maximum attempts reached. Sending to DLQ.")

                        send_to_dlq(
                            dlq_producer,
                            message,
                            CONSUMER_GROUP,
                            error,
                            retry_count=attempt
                        )

                        # Commit only after DLQ acknowledgement.
                        commit_message(consumer, message)

    except KeyboardInterrupt:
        print("Consumer stopped.")

    finally:
        consumer.close()
        dlq_producer.close()


if __name__ == "__main__":
    main()
