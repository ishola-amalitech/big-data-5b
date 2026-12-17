"""Verify file arrival order, late disposition, and scoreboard commit recovery."""

from __future__ import annotations

import csv
import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg
from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from jobs.category_scoreboard import INPUT_SCHEMA, aggregate, publish_counts
from jobs.feed_schema import CatalogueProduct
from jobs.postgres_sink import write_batch
from jobs.publish_scoreboard_input import publish_available
from jobs.validate_feed import BINARY_SCHEMA, classify, read_records
from tests.fixtures import checkpoint_parent

# Use one product and category for the fixture so the publication delta is
# attributable to arrival order and retry, without another grouping variable.
PRODUCTS: list[CatalogueProduct] = [
    {"product_id": 9015, "name": "Fixture product", "category": "Fashion", "price": 12.50},
]
INJECTED_FAILURE = "stage 4 intentional failure after committing scoreboard"


def deliver(ready: Path, sequence: int, event: int, event_time: datetime, label: str = "checkout") -> None:
    filename = f"events_{sequence:06d}_{event:013x}.csv"
    temporary = ready / f".{filename}.partial"
    with temporary.open("x", newline="", encoding="utf-8") as stream:
        csv.writer(stream).writerow((
            f"e-{event:013x}", event_time.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
            "fixture-session", "", "9015", "Fashion", label, 1, "12.50",
            "GHS", "desktop", "Accra",
        ))
    try:
        os.link(temporary, ready / filename)
    finally:
        temporary.unlink()


def verify_arrivals(spark: SparkSession, root: Path, feed: str) -> Path:
    ready = root / "ready"
    ready.mkdir()
    files = spark.readStream.format("binaryFile").schema(BINARY_SCHEMA).load(str(ready))

    def store(batch: DataFrame, batch_id: int) -> None:
        write_batch(batch, batch_id, feed)

    raw_query = (
        classify(read_records(files), PRODUCTS).writeStream.foreachBatch(store)
        .option("checkpointLocation", str(root / "raw-progress"))
        .trigger(processingTime="1 second").start()
    )
    now = datetime.now(timezone.utc)
    try:
        raw_query.processAllAvailable()
        deliver(ready, 3, 1, now - timedelta(seconds=5))
        raw_query.processAllAvailable()
        deliver(ready, 1, 2, now - timedelta(seconds=20))
        raw_query.processAllAvailable()
        deliver(ready, 2, 3, now - timedelta(days=2))
        raw_query.processAllAvailable()
        deliver(ready, 4, 4, now - timedelta(seconds=5), label="unsupported-action")
        raw_query.processAllAvailable()
    finally:
        raw_query.stop()

    with psycopg.connect(connect_timeout=5) as connection:
        rows = connection.execute("""
            SELECT outcome, count(*) FROM shopper.event_receipts
            WHERE feed_id = %s GROUP BY outcome ORDER BY outcome
        """, (feed,)).fetchall()
        assert rows == [("accepted", 3), ("quarantined", 1)], rows
        assert connection.execute("""
            SELECT quarantine_reason FROM shopper.quarantine WHERE feed_id = %s
        """, (feed,)).fetchall() == [("unknown_event_type",)]
        dispositions = connection.execute("""
            SELECT count(*) FILTER (WHERE exclusion_reason IS NULL),
                   count(*) FILTER (WHERE exclusion_reason = 'closed_reporting_day')
            FROM shopper.scoreboard_input WHERE feed_id = %s
        """, (feed,)).fetchone()
        assert dispositions == (2, 1), dispositions

    outbox = root / "outbox"
    outbox.mkdir()
    position = publish_available(outbox, feed, 0)
    assert position > 0 and publish_available(outbox, feed, position) == position
    print("File sequences 3, 1, 2 landed in separate batches. Raw purchases: 3. Eligible: 2. Closed day: 1.", flush=True)
    print("An unmapped event type was quarantined and excluded from the scoreboard outbox.", flush=True)
    return outbox


def read_scoreboard(feed: str) -> list[tuple[date, str, int, int, int, int, datetime]]:
    with psycopg.connect(connect_timeout=5) as connection:
        return [
            (day, category, views, carts, purchases, batch, published)
            for day, category, views, carts, purchases, batch, published in connection.execute("""
                SELECT event_day, category, views, cart_additions, purchases, last_batch_id, published_at
                FROM shopper.category_scoreboard
                WHERE feed_id = %s AND generation = 'recovery-probe'
                ORDER BY event_day, category
            """, (feed,)).fetchall()
        ]


def verify_scoreboard_retry(
    spark: SparkSession, root: Path, feed: str, outbox: Path,
) -> None:
    checkpoint = root / "score-progress"
    source = spark.readStream.schema(INPUT_SCHEMA).option("maxFilesPerTrigger", 1).json(str(outbox))

    def start(*, fail_after_commit: bool) -> StreamingQuery:
        def publish(batch: DataFrame, batch_id: int) -> None:
            query_id: str = json.loads((checkpoint / "metadata").read_text(encoding="utf-8"))["id"]
            publish_counts(batch, batch_id, feed, "recovery-probe", query_id)
            if fail_after_commit:
                raise RuntimeError(INJECTED_FAILURE)

        return (
            aggregate(source).writeStream.outputMode("update").foreachBatch(publish)
            .option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start()
        )

    try:
        start(fail_after_commit=True).awaitTermination()
    except StreamingQueryException as error:
        assert INJECTED_FAILURE in str(error), str(error)
    else:
        raise AssertionError("Expected the test fault to interrupt the scoreboard checkpoint")

    assert (checkpoint / "offsets/0").is_file() and not (checkpoint / "commits/0").exists()
    first = read_scoreboard(feed)
    assert first and sum(row[4] for row in first) == 2, first
    start(fail_after_commit=False).awaitTermination()
    assert (checkpoint / "commits/0").is_file()
    assert read_scoreboard(feed) == first
    print("Scoreboard retried the committed batch from the same checkpoint and preserved its counts and publication time.", flush=True)


def main() -> None:
    feed = f"pipeline-proof-{uuid4()}"
    spark = SparkSession.builder.appName("VerifyPipeline").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        with TemporaryDirectory(dir=checkpoint_parent(), prefix="pipeline-proof-") as folder:
            root = Path(folder)
            outbox = verify_arrivals(spark, root, feed)
            verify_scoreboard_retry(spark, root, feed, outbox)
    finally:
        spark.stop()
        with psycopg.connect(connect_timeout=5) as connection:
            connection.execute("DELETE FROM shopper.category_scoreboard WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.scoreboard_generations WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.event_receipts WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.scoreboard_outbox WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.raw_events WHERE feed_id = %s", (feed,))
            connection.execute("DELETE FROM shopper.event_identity WHERE feed_id = %s", (feed,))


if __name__ == "__main__":
    main()
