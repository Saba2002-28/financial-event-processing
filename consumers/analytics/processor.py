
from decimal import Decimal
from consumers.common.validator import validate_transaction


def process_transaction(event):
    # Validate the event before processing it.
    validate_transaction(event)

    transaction_type = event["transaction_type"]
    amount = Decimal(event["amount"])

    if transaction_type == "DEPOSIT":
        balance_change = amount
    elif transaction_type == "WITHDRAWAL":
        balance_change = -amount

    result = {
        "event_id": event["event_id"],
        "transaction_id": event["transaction_id"],
        "account_id": event["account_id"],
        "transaction_type": transaction_type,
        "amount": str(amount),
        "balance_change": str(balance_change),
        "currency": event["currency"]
    }

    return result
