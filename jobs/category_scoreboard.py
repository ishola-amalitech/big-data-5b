"""Aggregate eligible accepted events and publish daily category totals."""

import argparse
import json
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

INPUT_SCHEMA = T.StructType([
    T.StructField("event_time", T.TimestampType()),
    T.StructField("category", T.StringType()),
    T.StructField("event_type", T.StringType()),
])
UPSERT = """
INSERT INTO shopper.category_scoreboard AS saved (
    feed_id, generation, event_day, category, views, cart_additions, purchases, last_batch_id
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (feed_id, generation, event_day, category) DO UPDATE SET
    views = EXCLUDED.views,
    cart_additions = EXCLUDED.cart_additions,
    purchases = EXCLUDED.purchases,
    last_batch_id = EXCLUDED.last_batch_id,
    published_at = statement_timestamp()
WHERE saved.last_batch_id < EXCLUDED.last_batch_id
"""


def aggregate(events: DataFrame) -> DataFrame:
    # The watermark can evict a UTC-day group after the feed advances beyond
    # the day plus its grace. PostgreSQL filters closed days before this query,
    # so a late event cannot slip in during Spark's watermark update delay.
    return (
        events.withWatermark("event_time", "12 hours")
        .groupBy(F.window("event_time", "1 day"), "category")
        .agg(
            F.count_if(F.col("event_type") == "view").alias("views"),
            F.count_if(F.col("event_type") == "add_to_cart").alias("cart_additions"),
            F.count_if(F.col("event_type") == "purchase").alias("purchases"),
        )
        .select(F.to_date("window.start").alias("event_day"), "category", "views", "cart_additions", "purchases")
    )


def publish_counts(
    batch: DataFrame, batch_id: int, feed_id: str, generation: str, checkpoint_id: str,
) -> None:
    # These are full state totals, so retrying a batch never adds to a count.
    values = [(feed_id, generation, *tuple(row), batch_id) for row in batch.collect()]
    if values:
        with psycopg.connect(connect_timeout=5) as connection, connection.cursor() as cursor:
            cursor.execute("""
                INSERT INTO shopper.scoreboard_generations (feed_id, generation, checkpoint_id)
                VALUES (%s, %s, %s) ON CONFLICT (feed_id, generation) DO NOTHING
            """, (feed_id, generation, checkpoint_id))
            cursor.execute("""
                SELECT checkpoint_id::text FROM shopper.scoreboard_generations
                WHERE feed_id = %s AND generation = %s
            """, (feed_id, generation))
            if cursor.fetchone() != (checkpoint_id,):
                raise ValueError("Use the generation's original checkpoint or start a new generation")
            cursor.executemany(UPSERT, values)
        print(f"Published {len(values)} scoreboard group(s) for batch {batch_id}.", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--feed", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    if (args.input / ".publisher.lock").read_text(encoding="utf-8").strip() != args.feed:
        parser.error("The input directory was published for a different feed")
    spark = SparkSession.builder.appName("CategoryScoreboard").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # Every input file represents a sequential page of the outbox. Processing
    # one page per batch keeps the event-time state advance aligned with it.
    events = (
        spark.readStream.schema(INPUT_SCHEMA)
        .option("mode", "FAILFAST")
        .option("pathGlobFilter", "events_*.json")
        .option("maxFilesPerTrigger", 1)
        .json(str(args.input))
    )

    def store_batch(batch: DataFrame, batch_id: int) -> None:
        metadata = Path(args.checkpoint) / "metadata"
        checkpoint_id: str = json.loads(metadata.read_text(encoding="utf-8"))["id"]
        publish_counts(batch, batch_id, args.feed, args.generation, checkpoint_id)

    writer = (
        aggregate(events).writeStream.outputMode("update").foreachBatch(store_batch)
        .option("checkpointLocation", args.checkpoint)
    )
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="1 minute")
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
