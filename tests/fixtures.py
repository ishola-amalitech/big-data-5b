"""Named field values for the shopper CSV and PostgreSQL integration checks."""

from os import getenv

from jobs.feed_schema import BASE_HEADER


def purchase_payload(
    event_id: str, event_time: str, *, category: str = "Fashion", quantity: int = 1,
) -> list[str]:
    fields = {
        "event_id": event_id, "event_time": event_time, "session_id": "", "customer_id": "",
        "product_id": "9015", "category": category, "event_type": "purchase",
        "quantity": str(quantity), "unit_price": "12.50", "currency": "GHS",
        "device": "desktop", "city": "Accra",
    }
    return [fields[column] for column in BASE_HEADER]


def checkpoint_parent() -> str | None:
    """Use the configured checkpoint mount or the host's temporary directory."""
    return getenv("CHECKPOINT_DIR") or None
