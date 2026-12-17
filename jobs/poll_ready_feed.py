"""Benchmark a single-process folder reader against Spark ingestion."""

import argparse
import csv
import json
import re
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from itertools import islice
from pathlib import Path
from time import monotonic, sleep

from jobs.feed_schema import BASE_HEADER, EVENT_TYPES, EXPERIMENT_HEADER, CatalogueProduct
from jobs.postgres_sink import store_rows

BASE_LINE = ",".join(BASE_HEADER)
EXPERIMENT_LINE = ",".join(EXPERIMENT_HEADER)
HEADER_LIKE = re.compile(r"(^|,)\s*(event_id|event_time)\s*(,|$)")
CSV_RECORD = re.compile(r'^(?:"(?:[^"]|"")*"|[^",]*)(?:,(?:"(?:[^"]|"")*"|[^",]*))*$')
QUOTED_FIELD = re.compile(r'"(?:[^"]|"")*"')
EVENT_ID = re.compile(r"e-[0-9a-f]{13}")
QUANTITY = re.compile(r"0*[1-9][0-9]*")
PLAIN_PRICE = re.compile(r"[0-9]+(?:\.[0-9]{1,2})?")
FORMATTED_PRICE = re.compile(r"(?:GHS [0-9]+(?:\.[0-9]{1,2})?|[0-9]{1,3}(?:,[0-9]{3})+\.[0-9]{2})")
CENT = Decimal("0.01")


def utc_timestamp(text: str) -> datetime | None:
    if re.fullmatch(r"[0-9]{13}", text):
        return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=int(text))
    formats = (
        (r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}", "%Y-%m-%d %H:%M:%S"),
        (r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:Z|[+-][0-9]{2}:[0-9]{2})", "%Y-%m-%dT%H:%M:%S%z"),
        (r"[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}", "%d/%m/%Y %H:%M"),
    )
    for pattern, date_format in formats:
        if re.fullmatch(pattern, text):
            try:
                timestamp = datetime.strptime(text, date_format)
            except ValueError:
                return None
            return (
                timestamp.replace(tzinfo=timezone.utc) if timestamp.tzinfo is None
                else timestamp.astimezone(timezone.utc)
            )
    return None


def price_value(price: str, currency: str, product: CatalogueProduct | None) -> tuple[Decimal | None, str | None]:
    # Use the same precision and catalogue check as the Spark decimal columns.
    if currency == "GHp":
        digits = price.lstrip("0") or "0"
        if not re.fullmatch(r"[0-9]+", price) or len(digits) > 14:
            return None, "invalid_pesewa_price"
        return Decimal(digits).scaleb(-2), None
    if currency != "GHS":
        return None, "unsupported_currency"
    if price in ("", "N/A", "null"):
        return None, "missing_price"
    formatted = bool(FORMATTED_PRICE.fullmatch(price))
    if formatted or PLAIN_PRICE.fullmatch(price):
        amount = Decimal(price.removeprefix("GHS ").replace(",", ""))
        if amount < 10**12:
            if formatted and (product is None or amount != Decimal(str(product["price"])).quantize(CENT)):
                return None, "formatted_price_unverified"
            return amount.quantize(CENT), None
    return None, "formatted_price_unverified" if formatted else "invalid_price"


def file_rows(path: Path, products: dict[str, CatalogueProduct]) -> Iterator[tuple[object, ...]]:
    """Map one physical record at a time to the existing SQL staging contract."""
    text = path.read_text(encoding="utf-8")
    if not text:
        return
    lines = text.removesuffix("\n").split("\n")
    first = lines[0]
    has_header = first in (BASE_LINE, EXPERIMENT_LINE) or bool(HEADER_LIKE.search(first))
    unsupported_header = has_header and first not in (BASE_LINE, EXPERIMENT_LINE)
    widths = [QUOTED_FIELD.sub("", line).count(",") + 1 for line in lines]
    expected_width = len(BASE_HEADER)
    if first == EXPERIMENT_LINE or (first != BASE_LINE and len(EXPERIMENT_HEADER) in widths):
        expected_width = len(EXPERIMENT_HEADER)

    for line_number, (line, width) in enumerate(zip(lines, widths), start=1):
        if line_number == 1 and has_header:
            continue
        valid_csv = bool(CSV_RECORD.fullmatch(line))
        fields = next(csv.reader([line])) if valid_csv else []
        base_fields = (fields + [""] * len(BASE_HEADER))[:len(BASE_HEADER)]
        event_id, time_text, session, customer, product_id, _, label, qty, price, currency, device, city = base_fields
        reason = None
        if unsupported_header:
            reason = "unsupported_header"
        elif not valid_csv:
            reason = "invalid_csv"
        elif width != expected_width:
            reason = "wrong_field_count"
        elif not EVENT_ID.fullmatch(event_id):
            reason = "invalid_event_id"
        if reason:
            yield (path.name, line_number, line, event_id or None, *([None] * 12), reason)
            continue

        timestamp = utc_timestamp(time_text)
        event_type = EVENT_TYPES.get(label.lower())
        product = products.get(product_id)
        quantity_digits = qty.lstrip("0")
        quantity = int(quantity_digits) if len(quantity_digits) <= 10 and QUANTITY.fullmatch(qty) else None
        amount, price_error = price_value(price, currency, product)
        if timestamp is None:
            reason = "invalid_date" if time_text else "missing_date"
        elif event_type is None:
            reason = "unknown_event_type"
        elif product is None:
            reason = "unknown_product" if product_id else "missing_product"
        elif quantity is None or quantity > 2_147_483_647:
            reason = "invalid_quantity"
            quantity = None
        else:
            reason = price_error
        yield (
            path.name, line_number, line, event_id, base_fields,
            timestamp, timestamp.date() if timestamp else None, event_type, product_id or None,
            product["category"] if product else None, quantity, amount,
            session or None, customer or None, device or None, city or None, reason,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ready", required=True, type=Path)
    parser.add_argument("--postgres-feed", required=True)
    parser.add_argument("--interval", type=float, default=2)
    parser.add_argument("--max-files", type=int, default=32)
    args = parser.parse_args()
    if not 0 < args.interval < float("inf") or args.max_files < 1:
        parser.error("Use a positive polling interval and file limit")
    catalogue = json.loads((args.ready / ".catalogue.json").read_text(encoding="utf-8"))
    products = {str(product["product_id"]): product for product in catalogue["products"]}
    processed: set[Path] = set()
    print("Folder reader ready", flush=True)
    try:
        while True:
            started = monotonic()
            unseen = (path for path in sorted(args.ready.glob("events_*.csv")) if path not in processed)
            batch = list(islice(unseen, args.max_files))
            if batch:
                # After a restart the reader rescans the ready directory. The
                # shared sink skips same-file positions already committed.
                outcomes = store_rows((row for path in batch for row in file_rows(path, products)), args.postgres_feed)
                processed.update(batch)
                print(f"Committed {len(batch)} file(s): {outcomes}", flush=True)
            sleep(max(0, args.interval - (monotonic() - started)))
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()
