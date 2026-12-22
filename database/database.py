
import os
import psycopg2


def connect_database():
    """
    Establish a connection to the PostgreSQL database.
    Database configuration is read from environment variables.
    """

    connection = psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        database=os.getenv("DB_NAME", "financial_db"),
        user=os.getenv("DB_USER", "financial_user"),
        password=os.getenv("DB_PASSWORD")
    )

    return connection


def save_analytics_result(result):
    """
    Save an analytics result atomically.
    Return False if this consumer group already processed the event.
    """

    connection = connect_database()

    try:
        with connection:
            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    INSERT INTO processed_events
                        (consumer_group, event_id)
                    VALUES (%s, %s)
                    ON CONFLICT (consumer_group, event_id)
                    DO NOTHING
                    RETURNING event_id
                    """,
                    ("analytics-group", result["event_id"])
                )

                if cursor.fetchone() is None:
                    return False

                cursor.execute(
                    """
                    INSERT INTO analytics_results (
                        event_id,
                        transaction_id,
                        account_id,
                        transaction_type,
                        amount,
                        balance_change,
                        currency
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        result["event_id"],
                        result["transaction_id"],
                        result["account_id"],
                        result["transaction_type"],
                        result["amount"],
                        result["balance_change"],
                        result["currency"]
                    )
                )

        return True

    finally:
        connection.close()


def save_fraud_result(result):
    """
    Save a fraud detection result atomically.
    Return False if this consumer group already processed the event.
    """

    connection = connect_database()

    try:
        with connection:
            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    INSERT INTO processed_events
                        (consumer_group, event_id)
                    VALUES (%s, %s)
                    ON CONFLICT (consumer_group, event_id)
                    DO NOTHING
                    RETURNING event_id
                    """,
                    ("fraud-group", result["event_id"])
                )

                if cursor.fetchone() is None:
                    return False

                cursor.execute(
                    """
                    INSERT INTO fraud_results (
                        event_id,
                        transaction_id,
                        account_id,
                        transaction_type,
                        amount,
                        currency,
                        is_suspicious,
                        reason
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        result["event_id"],
                        result["transaction_id"],
                        result["account_id"],
                        result["transaction_type"],
                        result["amount"],
                        result["currency"],
                        result["is_suspicious"],
                        result["reason"]
                    )
                )

        return True

    finally:
        connection.close()
