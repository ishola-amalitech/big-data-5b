"""Validate completed shopper files with Spark Structured Streaming."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, functions as F, types as T

from jobs.feed_schema import (
    BASE_HEADER,
    CATEGORY_ALIASES,
    EVENT_TYPES,
    CatalogueProduct,
    FeedCatalogue,
)

BINARY_SCHEMA = T.StructType([
    T.StructField("path", T.StringType(), False),
    T.StructField("modificationTime", T.TimestampType(), False),
    T.StructField("length", T.LongType(), False),
    T.StructField("content", T.BinaryType(), True),
])
CSV_SCHEMA = ", ".join(f"{name} STRING" for name in (*BASE_HEADER, "ab_variant"))
CSV_RECORD = r'^(?:"(?:[^"]|"")*"|[^",]*)(?:,(?:"(?:[^"]|"")*"|[^",]*))*$'
QUOTED_FIELD = r'"(?:[^"]|"")*"'


def literal_map(values: Mapping[str, str | float]) -> Column:
    return F.create_map(*[F.lit(value) for pair in values.items() for value in pair])


def read_records(files: DataFrame) -> DataFrame:
    """Extract each record once and attach its location in the delivery."""
    file_lines = files.where(F.col("length") > 0).select(
        F.regexp_extract("path", r"([^/]+)$", 1).alias("source_file"),
        F.split(F.regexp_replace(F.decode("content", "UTF-8"), r"\r?\n$", ""), r"\r?\n")
        .alias("lines"),
    )
    # This generator writes one physical line per record, including quoted
    # commas. Count separators outside quoted fields before Spark CSV parsing
    # so its permissive handling of short or wide records cannot hide defects.
    widths = F.transform(
        "lines", lambda line: F.size(F.split(F.regexp_replace(line, QUOTED_FIELD, ""), ","))
    )
    first = F.get("lines", 0)
    base = ",".join(BASE_HEADER)
    extended = base + ",ab_variant"
    header_like = first.rlike(r"(^|,)\s*(event_id|event_time)\s*(,|$)")
    known_header = first.isin(base, extended)
    shaped = file_lines.select(
        "source_file",
        F.when(header_like, ~known_header).otherwise(F.lit(False)).alias("unsupported_header"),
        (known_header | header_like).alias("has_header"),
        F.when(first == base, 12).when(first == extended, 13)
        .when(F.array_contains(widths, 13), 13).otherwise(12).alias("expected_width"),
        F.posexplode("lines").alias("line_offset", "raw_record"),
    )
    records = shaped.where((F.col("line_offset") != 0) | ~F.col("has_header"))
    return records.select(
        "source_file", (F.col("line_offset") + 1).alias("source_line"), "raw_record",
        "expected_width", "unsupported_header",
        F.size(F.split(F.regexp_replace("raw_record", QUOTED_FIELD, ""), ",")).alias("field_count"),
        F.col("raw_record").rlike(CSV_RECORD).alias("valid_csv"),
        F.from_csv("raw_record", CSV_SCHEMA, {"escape": '"'}).alias("fields"),
    )


def classify(records: DataFrame, products: list[CatalogueProduct]) -> DataFrame:
    """Normalize valid fields and attach a primary quarantine reason."""
    fields = records.select("*", "fields.*").drop("fields")
    catalogue_categories = literal_map({str(p["product_id"]): p["category"] for p in products})
    catalogue_prices = literal_map({str(p["product_id"]): p["price"] for p in products})
    supplied_time = F.col("event_time")
    event_time = F.coalesce(
        F.when(
            supplied_time.rlike(r"^[0-9]{13}$"),
            F.timestamp_millis(supplied_time.try_cast("bigint")),
        ),
        F.try_to_timestamp(supplied_time, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(supplied_time, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        F.try_to_timestamp(supplied_time, F.lit("dd/MM/yyyy HH:mm")),
    )
    event_type = F.element_at(literal_map(EVENT_TYPES), F.lower("event_type"))
    category = F.element_at(catalogue_categories, F.col("product_id"))
    expected_price = F.element_at(catalogue_prices, F.col("product_id")).cast("decimal(14,2)")
    price = F.col("unit_price")
    is_pesewa = F.col("currency") == "GHp"
    integer = F.coalesce(price.rlike(r"^[0-9]+$"), F.lit(False))
    plain_price = price.rlike(r"^[0-9]+(?:\.[0-9]{1,2})?$")
    formatted_price = price.rlike(r"^(?:GHS [0-9]+(?:\.[0-9]{1,2})?|[0-9]{1,3}(?:,[0-9]{3})+\.[0-9]{2})$")
    price_digits = F.regexp_replace(F.regexp_replace(price, r"^GHS ", ""), ",", "")
    decimal_price = price_digits.try_cast("decimal(16,2)")
    amount = F.when(is_pesewa, decimal_price / F.lit(100)).otherwise(decimal_price).cast("decimal(14,2)")
    quantity_text = F.col("quantity")
    quantity = quantity_text.try_cast("int")
    valid_quantity = F.coalesce(quantity_text.rlike(r"^0*[1-9][0-9]*$"), F.lit(False))
    known_currency = F.coalesce(F.col("currency").isin("GHS", "GHp"), F.lit(False))
    missing_date = F.when(supplied_time.isNull(), "missing_date").otherwise("invalid_date")
    missing_product = F.when(F.col("product_id").isNull(), "missing_product").otherwise(
        "unknown_product"
    )
    valid_id = F.coalesce(F.col("event_id").rlike(r"^e-[0-9a-f]{13}$"), F.lit(False))
    identity_is_readable = (
        ~F.col("unsupported_header") & F.col("valid_csv")
        & (F.col("field_count") == F.col("expected_width")) & valid_id
    )
    # Compare the original decoded fields before normalization. A different
    # CSV quoting choice or the optional experiment tag does not change them.
    base_payload = F.when(
        identity_is_readable, F.array(*[F.coalesce(F.col(name), F.lit("")) for name in BASE_HEADER])
    )
    reason = (
        F.when(F.col("unsupported_header"), "unsupported_header")
        .when(~F.col("valid_csv"), "invalid_csv")
        .when(F.col("field_count") != F.col("expected_width"), "wrong_field_count")
        .when(~valid_id, "invalid_event_id")
        .when(event_time.isNull(), missing_date)
        .when(event_type.isNull(), "unknown_event_type")
        .when(category.isNull(), missing_product)
        .when(~valid_quantity | quantity.isNull(), "invalid_quantity")
        .when(is_pesewa & (~integer | amount.isNull()), "invalid_pesewa_price")
        .when(~known_currency, "unsupported_currency")
        .when(price.isNull() | price.isin("N/A", "null"), "missing_price")
        .when(~is_pesewa & formatted_price & ~amount.eqNullSafe(expected_price), "formatted_price_unverified")
        .when(~is_pesewa & (~(plain_price | formatted_price) | amount.isNull()), "invalid_price")
    )
    return fields.select(
        "source_file", "source_line", "raw_record", "event_id", "session_id", "customer_id",
        "product_id", "device", "city", "ab_variant",
        F.col("category").alias("supplied_category"),
        F.element_at(literal_map(CATEGORY_ALIASES), F.lower(F.trim("category"))).alias("mapped_category"),
        category.alias("category"), event_type.alias("event_type"), event_time.alias("event_time"),
        F.to_date(event_time).alias("event_day"), quantity.alias("quantity"), amount.alias("unit_price_ghs"),
        price.alias("supplied_unit_price"), F.col("currency").alias("supplied_currency"),
        reason.alias("quarantine_reason"), base_payload.alias("base_payload"),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ready", type=Path, required=True)
    sink = parser.add_mutually_exclusive_group(required=True)
    sink.add_argument("--output")
    sink.add_argument("--postgres-feed", help="Stable feed identifier used across retries and re-uploads")
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--max-files-per-trigger", type=int, default=32)
    trigger = parser.add_mutually_exclusive_group()
    trigger.add_argument("--available-now", action="store_true")
    trigger.add_argument("--trigger-seconds", type=int, help="Polling interval for a continuous run")
    args = parser.parse_args()
    if args.trigger_seconds is not None and args.trigger_seconds <= 0:
        parser.error("--trigger-seconds must be positive")
    catalogue: FeedCatalogue = json.loads((args.ready / ".catalogue.json").read_text(encoding="utf-8"))
    spark = SparkSession.builder.appName("ShopperFileValidation").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    files = (
        spark.readStream.format("binaryFile").schema(BINARY_SCHEMA)
        .option("pathGlobFilter", "events_*.csv")
        .option("maxFilesPerTrigger", args.max_files_per_trigger)
        .load(str(args.ready))
    )
    output = classify(read_records(files), catalogue["products"])
    feed_id = args.postgres_feed
    if feed_id is not None:
        from jobs.postgres_sink import write_batch

        def store_batch(batch: DataFrame, batch_id: int) -> None:
            write_batch(batch, batch_id, feed_id)

        writer = output.writeStream.foreachBatch(store_batch)
    else:
        writer = output.drop("base_payload").writeStream.format("parquet").option("path", args.output)
    writer = writer.option("checkpointLocation", args.checkpoint)
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    elif args.trigger_seconds is not None:
        writer = writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    query = writer.start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
