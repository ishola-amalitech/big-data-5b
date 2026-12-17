"""Exercise the one-minute scoreboard trigger with controlled late arrivals."""

from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4
import json

import psycopg
from pyspark.sql import DataFrame, SparkSession

from jobs.category_scoreboard import INPUT_SCHEMA, aggregate, publish_counts
from jobs.publish_scoreboard_input import publish_available
from tests.fixtures import checkpoint_parent, purchase_payload

YESTERDAY = date(2026, 12, 15)
TODAY = date(2026, 12, 16)


def add_purchase(feed: str, sequence: int, event_time: str, admission: str) -> None:
    """Seed normalized rows and admission times for the scoreboard cutoff check.

    This fixture deliberately bypasses ingestion validation and is not an
    end-to-end ingestion check. The pipeline integration covers that path.
    """
    event_id = f"e-{sequence:013x}"
    with psycopg.connect(connect_timeout=5) as connection:
        connection.execute("""
            INSERT INTO shopper.event_identity (feed_id, event_id, base_payload)
            VALUES (%s, %s, %s)
        """, (feed, event_id, purchase_payload(event_id, event_time)))
        connection.execute("""
            INSERT INTO shopper.raw_events (
                feed_id, event_id, source_file, source_line, event_time, event_day, event_type,
                product_id, category, quantity, unit_price_ghs
            ) VALUES (%s, %s, 'controlled.csv', %s, %s, %s, 'purchase', '9015', 'Fashion', 1, 12.50)
        """, (feed, event_id, sequence, event_time, event_time[:10]))
        connection.execute("""
            UPDATE shopper.scoreboard_outbox SET admitted_at = %s WHERE feed_id = %s AND event_id = %s
        """, (admission, feed, event_id))


def wait_for_purchase(feed: str, day: date, expected: int) -> datetime:
    deadline = monotonic() + 115
    with psycopg.connect(autocommit=True, connect_timeout=5) as connection:
        while monotonic() < deadline:
            row = connection.execute("""
                SELECT purchases, published_at FROM shopper.category_scoreboard
                WHERE feed_id = %s AND generation = 'probe' AND event_day = %s AND category = 'Fashion'
            """, (feed, day)).fetchone()
            if row is not None and row[0] == expected:
                return row[1]
            sleep(0.5)
    raise AssertionError(f"Timed out waiting for {expected} purchases on {day}")


def main() -> None:
    feed = f"scoreboard-test-{uuid4()}"
    spark = SparkSession.builder.appName("VerifyLiveScoreboard").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        with TemporaryDirectory(dir=checkpoint_parent(), prefix="scoreboard-probe-") as name:
            root = Path(name)
            ready = root / "input"
            ready.mkdir()
            checkpoint = root / "progress"
            add_purchase(feed, 1, "2026-12-15T23:55:00Z", "2026-12-16T11:59:50Z")
            position = publish_available(ready, feed, 0)
            source = (
                spark.readStream.schema(INPUT_SCHEMA).option("maxFilesPerTrigger", 1).json(str(ready))
            )

            def write(batch: DataFrame, batch_id: int) -> None:
                query_id = json.loads((checkpoint / "metadata").read_text(encoding="utf-8"))["id"]
                publish_counts(batch, batch_id, feed, "probe", query_id)

            query = (
                aggregate(source).writeStream.outputMode("update").foreachBatch(write)
                .option("checkpointLocation", str(checkpoint)).trigger(processingTime="1 minute").start()
            )
            try:
                baseline = wait_for_purchase(feed, YESTERDAY, 1)
                add_purchase(feed, 2, "2026-12-15T22:30:00Z", "2026-12-16T11:59:59.999999Z")
                position = publish_available(ready, feed, position)
                before_cutoff = wait_for_purchase(feed, YESTERDAY, 2)
                print(f"Verified earlier event increased yesterday at {before_cutoff.isoformat()}.", flush=True)

                add_purchase(feed, 3, "2026-12-15T22:45:00Z", "2026-12-16T12:00:00Z")
                add_purchase(feed, 4, "2026-12-15T22:15:00Z", "2026-12-16T12:02:02Z")
                add_purchase(feed, 5, "2026-12-16T12:02:00Z", "2026-12-16T12:02:02Z")
                publish_available(ready, feed, position)
                after_cutoff = wait_for_purchase(feed, TODAY, 1)
                with psycopg.connect(connect_timeout=5) as connection:
                    counts = connection.execute("""
                        SELECT event_day, purchases FROM shopper.category_scoreboard
                        WHERE feed_id = %s AND generation = 'probe' ORDER BY event_day
                    """, (feed,)).fetchall()
                    excluded = connection.execute("""
                        SELECT count(*) FROM shopper.scoreboard_reconciliation
                        WHERE feed_id = %s AND exclusion_reason = 'closed_reporting_day'
                    """, (feed,)).fetchone()
                    raw_count = connection.execute(
                        "SELECT count(*) FROM shopper.raw_events WHERE feed_id = %s", (feed,)
                    ).fetchone()
                assert counts == [(YESTERDAY, 2), (TODAY, 1)], counts
                assert excluded == (2,) and raw_count == (5,), (excluded, raw_count)
                print(
                    f"Verified exact and past cutoff: 3 scoreboard purchases, 2 retained for reconciliation. "
                    f"PostgreSQL publication gaps: {(before_cutoff - baseline).total_seconds():.1f}s, "
                    f"{(after_cutoff - before_cutoff).total_seconds():.1f}s.", flush=True,
                )
            finally:
                query.stop()
    finally:
        spark.stop()
        with psycopg.connect(connect_timeout=5) as connection:
            connection.execute("DELETE FROM shopper.category_scoreboard WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.scoreboard_generations WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.scoreboard_outbox WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.raw_events WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.event_identity WHERE feed_id = %s", (feed,))


if __name__ == "__main__":
    main()
