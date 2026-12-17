"""Write one Spark micro-batch to the shopper event store."""

from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

WRITE_SQL = (Path(__file__).parent / "sql" / "write_event_batch.sql").read_text(encoding="utf-8")
STAGE_COLUMNS = (
    "source_file", "source_line", "raw_record", "event_id", "base_payload",
    "event_time", "event_day", "event_type", "product_id", "category", "quantity",
    "unit_price_ghs", "session_id", "customer_id", "device", "city",
    "quarantine_reason",
)
TEMP_TABLE = """
CREATE TEMP TABLE incoming_events (
    feed_id text NOT NULL,
    source_file text NOT NULL,
    source_line integer NOT NULL,
    raw_record text NOT NULL,
    event_id text,
    base_payload text[],
    event_time timestamptz,
    event_day date,
    event_type text,
    product_id text,
    category text,
    quantity integer,
    unit_price_ghs numeric(14,2),
    session_id text,
    customer_id text,
    device text,
    city text,
    validation_reason text,
    PRIMARY KEY (feed_id, source_file, source_line),
    CHECK (validation_reason IS NOT NULL OR (event_id IS NOT NULL AND base_payload IS NOT NULL))
) ON COMMIT DROP
"""


def store_rows(rows: Iterable[Iterable[object]], feed_id: str) -> dict[str, int]:
    """Commit identity, raw events, and delivery outcomes together."""
    with psycopg.connect(connect_timeout=5) as connection, connection.cursor() as cursor:
        # Serialize writes for a feed. Two writers cannot choose different
        # references for the same ID while processing overlapping batches.
        cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (feed_id,))
        cursor.execute(TEMP_TABLE)
        with cursor.copy("COPY incoming_events FROM STDIN") as copy:
            for row in rows:
                copy.write_row((feed_id, *tuple(row)))

        cursor.execute("""
            SELECT EXISTS (
                SELECT 1 FROM incoming_events AS b
                JOIN shopper.event_receipts AS r USING (feed_id, source_file, source_line)
                WHERE b.raw_record <> r.raw_record
            )
        """)
        if cursor.fetchone() == (True,):
            raise ValueError("A previously committed source position now has different contents")

        # A Spark retry can follow a successful database commit. Previously
        # accounted-for source positions have no additional effect.
        cursor.execute("""
            DELETE FROM incoming_events AS b
            USING shopper.event_receipts AS r
            WHERE (b.feed_id, b.source_file, b.source_line) =
                  (r.feed_id, r.source_file, r.source_line)
        """)
        cursor.execute(WRITE_SQL)
        cursor.execute("""
            SELECT r.outcome, count(*)
            FROM incoming_events AS b
            JOIN shopper.event_receipts AS r USING (feed_id, source_file, source_line)
            GROUP BY r.outcome
        """)
        return dict(cursor.fetchall())


def write_batch(batch: "DataFrame", batch_id: int, feed_id: str) -> None:
    from pyspark.sql import functions as F

    # Format the UTC timestamp in Spark to avoid interpreting a collected
    # Python datetime in the driver machine's timezone.
    rows = batch.withColumn(
        "event_time", F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
    ).select(*STAGE_COLUMNS).toLocalIterator()
    outcomes = store_rows(rows, feed_id)
    print(f"PostgreSQL committed Spark batch {batch_id}: {outcomes}", flush=True)
