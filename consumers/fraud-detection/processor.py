
from decimal import Decimal
from consumers.common.validator import validate_transaction


FRAUD_THRESHOLD = Decimal("800.00")


def process_transaction(event):
    # Validate the event before processing it.
    validate_transaction(event)

    transaction_type = event["transaction_type"]
    amount = Decimal(event["amount"])

    is_suspicious = amount > FRAUD_THRESHOLD

    if is_suspicious:
        reason = "Transaction amount exceeds the fraud threshold."
    else:
        reason = "No suspicious activity detected."

    result = {
        "event_id": event["event_id"],
        "transaction_id": event["transaction_id"],
        "account_id": event["account_id"],
        "transaction_type": transaction_type,
        "amount": str(amount),
        "currency": event["currency"],
        "is_suspicious": is_suspicious,
        "reason": reason
    }

    return result
