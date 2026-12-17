"""Check transactional recovery against the Compose PostgreSQL service."""

from __future__ import annotations

from uuid import uuid4

import psycopg
from psycopg.errors import CheckViolation

from jobs.postgres_sink import STAGE_COLUMNS, store_rows
from tests.fixtures import purchase_payload


def purchase(
    filename: str, line: int, event_id: str, *,
    category: str = "Fashion", quantity: int = 1, reason: str | None = None,
) -> tuple[object, ...]:
    payload = purchase_payload(
        event_id, "2026-12-16 12:00:00", category=category, quantity=quantity,
    )
    # Supply normalized values by name, then serialize in the sink's COPY order.
    fields = {
        "source_file": filename, "source_line": line, "raw_record": ",".join(payload),
        "event_id": event_id, "base_payload": payload, "event_time": "2026-12-16T12:00:00Z",
        "event_day": "2026-12-16", "event_type": "purchase", "product_id": "9015",
        "category": "Fashion", "quantity": quantity, "unit_price_ghs": "12.50",
        "session_id": None, "customer_id": None, "device": "desktop", "city": "Accra",
        "quarantine_reason": reason,
    }
    assert fields.keys() == set(STAGE_COLUMNS)
    return tuple(fields[column] for column in STAGE_COLUMNS)


def counts(feed_id: str) -> tuple[int, ...]:
    with psycopg.connect(connect_timeout=5) as connection:
        result = connection.execute("""
            SELECT (SELECT count(*) FROM shopper.event_identity WHERE feed_id = %s),
                   (SELECT count(*) FROM shopper.raw_events WHERE feed_id = %s),
                   (SELECT count(*) FROM shopper.event_receipts WHERE feed_id = %s)
        """, (feed_id, feed_id, feed_id)).fetchone()
        assert result is not None
        return result


def main() -> None:
    feed_id = f"sink-test-{uuid4()}"
    event = "e-0000000000001"
    first = purchase("source.csv", 1, event)
    broken_batch = [first, purchase("source.csv", 2, "e-0000000000002", quantity=-1)]
    try:
        try:
            store_rows(broken_batch, feed_id)
        except CheckViolation:
            assert counts(feed_id) == (0, 0, 0)
        else:
            raise AssertionError("The deliberately invalid normalized quantity committed")

        assert store_rows([first], feed_id) == {"accepted": 1}
        assert store_rows([first], feed_id) == {}
        assert store_rows([purchase("replay.csv", 1, event)], feed_id) == {"repeat": 1}
        conflict = purchase("replay.csv", 2, event, category="Groceries")
        malformed = purchase("replay.csv", 3, "e-0000000000003", reason="invalid_date")
        assert store_rows([conflict, malformed], feed_id) == {"quarantined": 2}
        assert store_rows([conflict, malformed], feed_id) == {}
        try:
            store_rows([purchase("source.csv", 1, event, category="Groceries")], feed_id)
        except ValueError:
            assert counts(feed_id) == (2, 1, 4)
        else:
            raise AssertionError("A changed record at a committed source position was accepted")

        with psycopg.connect(connect_timeout=5) as connection:
            assert connection.execute(
                "SELECT category FROM shopper.raw_events WHERE feed_id = %s", (feed_id,)
            ).fetchall() == [("Fashion",)]
            assert connection.execute("""
                SELECT quarantine_reason FROM shopper.quarantine WHERE feed_id = %s
                ORDER BY source_line
            """, (feed_id,)).fetchall() == [("conflicting_event_id",), ("invalid_date",)]
        print("Verified rollback, retry, renamed resend, conflict review, and altered source position.")
    finally:
        # Remove only rows created by this test's unique feed identifier.
        with psycopg.connect(connect_timeout=5) as connection:
            connection.execute("DELETE FROM shopper.event_receipts WHERE feed_id = %s", (feed_id,))
            if connection.execute("SELECT to_regclass('shopper.scoreboard_outbox') IS NOT NULL").fetchone() == (True,):
                connection.execute("DELETE FROM shopper.scoreboard_outbox WHERE feed_id = %s", (feed_id,))
            connection.execute("DELETE FROM shopper.raw_events WHERE feed_id = %s", (feed_id,))
            connection.execute("DELETE FROM shopper.event_identity WHERE feed_id = %s", (feed_id,))


if __name__ == "__main__":
    main()
