
from decimal import Decimal, InvalidOperation
from datetime import datetime


REQUIRED_FIELDS = [
    "event_id",
    "transaction_id",
    "account_id",
    "transaction_type",
    "amount",
    "currency",
    "timestamp",
    "status"
]

VALID_TRANSACTION_TYPES = ["DEPOSIT", "WITHDRAWAL"]


def validate_transaction(event):
    """
    Validate a financial transaction event.

    Raises ValueError if the event is invalid.
    Returns True if the event is valid.
    """

    # 1. Check that the event is a JSON object.
    if not isinstance(event, dict):
        raise ValueError("Transaction event must be a JSON object.")

    # 2. Check required fields.
    for field in REQUIRED_FIELDS:
        if field not in event:
            raise ValueError(f"Missing required field: {field}")

        value = event[field]

        if value is None or (
            isinstance(value, str) and not value.strip()
        ):
            raise ValueError(f"Field '{field}' cannot be empty.")

    # 3. Check transaction type.
    if event["transaction_type"] not in VALID_TRANSACTION_TYPES:
        raise ValueError(
            f"Unsupported transaction type: {event['transaction_type']}"
        )

    # 4. Check transaction amount.
    try:
        amount = Decimal(str(event["amount"]))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Transaction amount must be a valid number.")

    if not amount.is_finite() or amount <= 0:
        raise ValueError(
            "Transaction amount must be positive and finite."
        )

    # 5. Check timestamp.
    if not isinstance(event["timestamp"], str):
        raise ValueError("Timestamp must be a valid ISO 8601 timestamp.")

    try:
        datetime.fromisoformat(
            event["timestamp"].replace("Z", "+00:00")
        )
    except ValueError:
        raise ValueError("Timestamp must be a valid ISO 8601 timestamp.")

    # 6. Check transaction status.
    if event["status"] != "COMPLETED":
        raise ValueError(
            f"Unsupported transaction status: {event['status']}"
        )

    return True
