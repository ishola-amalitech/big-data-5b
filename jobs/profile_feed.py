"""Reconcile a completed folder feed against the generator's log."""

from __future__ import annotations

# This host-side baseline checks the files Milestone 3 will stream. It uses
# completed inputs and generator counts to establish expected row outcomes.

import argparse
import csv
import json
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import TypedDict

from jobs.feed_schema import BASE_HEADER, CATEGORY_ALIASES, EVENT_TYPES, EXPERIMENT_HEADER
from provided_resources.event_generator import CATEGORIES

CsvRow = tuple[str, ...]
Delivery = tuple[Path, str, int, list[CsvRow]]


class FindingLocation(TypedDict):
    file: str
    data_record: int


class FileResult(TypedDict):
    file: str
    rows: int
    outcomes: dict[str, int]


class ProfileResult(TypedDict):
    files: int
    source_rows: int
    outcomes: dict[str, int]
    quarantine_primary_reasons: dict[str, int]
    file_layouts: dict[str, int]
    files_with_older_minimum_than_previous: int
    field_counts: dict[int, int]
    event_time_formats: dict[str, int]
    accepted_event_types: dict[str, int]
    outcomes_by_event_type: dict[str, dict[str, int]]
    findings: dict[str, int]
    purchase_rows_by_finding: dict[str, int]
    conflicting_ids: int
    products_with_corroborated_price: int
    first_source_location_by_finding: dict[str, FindingLocation]
    per_file: list[FileResult]


EVENT_ID = re.compile(r"e-[0-9a-f]{13}")
PLAIN_PRICE = re.compile(r"[0-9]+(?:\.[0-9]{1,2})?")
GROUPED_PRICE = re.compile(r"[0-9]{1,3}(?:,[0-9]{3})+\.\d{2}")


def product_catalogue() -> dict[str, str]:
    # The supplied generator assigns keys consecutively in catalogue order.
    products: dict[str, str] = {}
    for category, names in CATEGORIES.items():
        first_key = 9001 + len(products)
        products.update({str(key): category for key in range(first_key, first_key + len(names))})
    return products


def read_file(path: Path) -> tuple[str, int, list[CsvRow]]:
    with path.open(newline="", encoding="utf-8") as stream:
        rows = [tuple(row) for row in csv.reader(stream, strict=True)]
    if not rows:
        return "empty", len(BASE_HEADER), rows
    if rows[0] == BASE_HEADER:
        return "base", len(BASE_HEADER), rows[1:]
    if rows[0] == EXPERIMENT_HEADER:
        return "with_ab_variant", len(EXPERIMENT_HEADER), rows[1:]
    if "event_id" in rows[0] or "event_time" in rows[0]:
        return "unsupported_header", len(rows[0]), rows[1:]

    # The generator chooses one layout per file. In a headerless delivery,
    # a complete 13-field record identifies the experiment layout. Looking
    # across the completed file keeps a short leading record from deciding
    # which layout applies to the rest. Keep that leading record in the count.
    has_experiment_column = any(len(row) == len(EXPERIMENT_HEADER) for row in rows)
    width = len(EXPERIMENT_HEADER) if has_experiment_column else len(BASE_HEADER)
    return "headerless", width, rows


def parse_time(value: str) -> tuple[str, datetime | None]:
    """Parse the feed's supported clocks onto a common UTC reporting day."""
    if re.fullmatch(r"[0-9]{13}", value):
        parsed = datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc)
        return "epoch_milliseconds", parsed
    for label, pattern in (
        ("utc_text", "%Y-%m-%d %H:%M:%S"),
        ("iso_offset", "%Y-%m-%dT%H:%M:%S%z"),
        ("day_first_minute", "%d/%m/%Y %H:%M"),
    ):
        try:
            parsed = datetime.strptime(value, pattern)
        except ValueError:
            continue
        # The simulator emits UTC when its text format omits the offset.
        return label, parsed.replace(tzinfo=parsed.tzinfo or timezone.utc).astimezone(timezone.utc)
    return "invalid_date" if value else "missing_date", None


def price_issue(price: str, currency: str) -> str | None:
    """Classify the supplied unit and price text before comparing amounts."""
    if currency == "GHp":
        if price.isascii() and price.isdecimal():
            return "price_in_pesewas"
        return "invalid_pesewa_price"
    if currency != "GHS":
        return "unsupported_currency"
    if PLAIN_PRICE.fullmatch(price):
        return None
    if price in ("", "N/A", "null"):
        return "missing_price"
    if price.startswith("GHS ") and PLAIN_PRICE.fullmatch(price[4:]):
        return "prefixed_price"
    if GROUPED_PRICE.fullmatch(price):
        return "grouped_price"
    return "invalid_price"


def inspect_row(
    row: CsvRow,
    landed_hint: datetime,
    catalogue: Mapping[str, str],
    price_reference: Mapping[str, Decimal],
) -> tuple[str | None, str, datetime | None, list[str], list[str]]:
    """Return all findings and the reasons that make a row ineligible."""
    (
        event_id, event_time_text, session, customer, product, category,
        label, quantity, price, currency, _, city,
    ) = row
    event_type = EVENT_TYPES.get(label.casefold())
    time_format, event_time = parse_time(event_time_text)
    issues: list[str] = []
    blocking: list[str] = []
    if not EVENT_ID.fullmatch(event_id):
        blocking.append("invalid_event_id")
    if event_time is None:
        blocking.append(time_format)
    if event_type is None:
        blocking.append("unknown_event_type")
    elif event_type != label:
        issues.append("event_type_alias")
    if event_type == "purchase" and label == "checkout":
        issues.append("checkout_purchase_alias")

    # Use a verified product ID as the category reference because the feed
    # can attach a valid category label to the wrong product.
    if product not in catalogue:
        blocking.append("unknown_product" if product else "missing_product")
    else:
        mapped_category = CATEGORY_ALIASES.get(category.strip().casefold())
        if category != mapped_category and mapped_category is not None:
            issues.append("category_alias")
        if mapped_category != catalogue[product]:
            issues.append("category_product_mismatch")

    if not re.fullmatch(r"0*[1-9][0-9]*", quantity):
        blocking.append("invalid_quantity")

    price_format = price_issue(price, currency)
    if price_format in ("prefixed_price", "grouped_price"):
        # A number can parse correctly while still disagreeing with the
        # simulator's observed fixed catalogue price for that product.
        issues.append(price_format)
        displayed_amount = Decimal(price.removeprefix("GHS ").replace(",", ""))
        if displayed_amount != price_reference.get(product):
            blocking.append("formatted_price_unverified")
    elif price_format == "price_in_pesewas":
        issues.append(price_format)
        reference = price_reference.get(product)
        # The unit makes an integer amount convertible. Flag a discrepancy
        # for review if the price reference supports a comparison.
        if reference is not None and Decimal(price) / 100 != reference:
            issues.append("pesewa_price_catalogue_mismatch")
    elif price_format is not None:
        blocking.append(price_format)

    # The category counts use the event ID and product. Missing customer
    # and session values limit attribution while leaving those counts usable.
    if not customer:
        issues.append("anonymous_customer")
    if not session:
        issues.append("missing_session")
    if city == "Lagos":
        issues.append("lagos_city")
    if "," in city:
        issues.append("quoted_city_comma")

    # These age bands describe the feed for diagnosis. The streaming job
    # still needs a late-arrival policy and a separate freshness measurement.
    if event_time is not None:
        delay = (landed_hint - event_time).total_seconds()
        if delay > 60:
            issues.append("event_over_60_seconds_old")
        if delay > 30 * 60:
            issues.append("event_over_30_minutes_old")
        if event_time.date() < landed_hint.date():
            issues.append("event_from_prior_utc_day")
    return event_type, time_format, event_time, issues, blocking


def generator_counts(log_path: Path) -> dict[str, int]:
    """Verify the generator's per-file counts against its completed run total."""
    log = log_path.read_text()
    files = {
        name: int(count)
        for name, count in re.findall(r"^  (events_\S+\.csv)  \((\d+) rows\)$", log, re.M)
    }
    footer = re.search(r"^(\d+) file\(s\), (\d+) row\(s\) written\.$", log, re.M)
    if footer is None or tuple(map(int, footer.groups())) != (len(files), sum(files.values())):
        raise ValueError("Generator log is incomplete or its totals do not reconcile")
    return files


def corroborate_prices(
    deliveries: Sequence[Delivery], catalogue: Mapping[str, str],
) -> dict[str, Decimal]:
    """Build a fixed-price reference from plain GHS amounts that agree."""
    # Keep ambiguous formatted values out of the reference used to check them.
    prices: defaultdict[str, set[Decimal]] = defaultdict(set)
    for _, layout, width, rows in deliveries:
        if layout == "unsupported_header":
            continue
        for row in rows:
            if len(row) != width:
                continue
            product, price, currency = row[4], row[8], row[9]
            if product in catalogue and currency == "GHS" and PLAIN_PRICE.fullmatch(price):
                prices[product].add(Decimal(price))
    return {product: values.pop() for product, values in prices.items() if len(values) == 1}


def profile(input_dir: Path, log_path: Path) -> ProfileResult:
    """Account for every record and preserve overlapping quality findings."""
    expected = generator_counts(log_path)
    paths = sorted(input_dir.glob("events_*.csv"))
    if {path.name for path in paths} != expected.keys():
        raise ValueError("Input filenames differ from the generator log")
    deliveries: list[Delivery] = []
    for path in paths:
        layout, width, rows = read_file(path)
        if len(rows) != expected[path.name]:
            raise ValueError(f"CSV records do not match the generator log for {path.name}")
        deliveries.append((path, layout, width, rows))

    catalogue = product_catalogue()
    price_reference = corroborate_prices(deliveries, catalogue)
    outcomes: Counter[str] = Counter()
    quarantine_reasons: Counter[str] = Counter()
    findings: Counter[str] = Counter()
    purchase_findings: Counter[str] = Counter()
    layouts: Counter[str] = Counter()
    timestamps: Counter[str] = Counter()
    accepted_types: Counter[str] = Counter()
    outcomes_by_event_type: defaultdict[str, Counter[str]] = defaultdict(Counter)
    widths: Counter[int] = Counter()
    original_payload: dict[str, CsvRow] = {}
    conflicting_ids: set[str] = set()
    finding_examples: dict[str, FindingLocation] = {}
    file_results: list[FileResult] = []
    previous_oldest = None
    non_monotonic_oldest_files = 0
    for path, layout, width, rows in deliveries:
        layouts[layout] += 1
        file_outcomes: Counter[str] = Counter()
        # The clock embedded in the filename is a coarse proxy for arrival.
        # A later file can carry an earlier event, so keep both clocks.
        timestamp = path.stem.rsplit("_", 1)[-1]
        hint = datetime.strptime(timestamp, "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
        oldest = None
        for index, row in enumerate(rows, 1):
            widths[len(row)] += 1
            event_type = None
            issues: list[str] = []
            if layout == "unsupported_header":
                blocking = ["unsupported_header"]
            elif len(row) != width:
                blocking = ["wrong_field_count"]
                if len(row) > 6:
                    event_type = EVENT_TYPES.get(row[6].casefold())
            else:
                # The experiment field describes delivery metadata. Compare
                # the original business fields before label or price conversion
                # can hide a disagreement between two rows with the same ID.
                payload = row[:len(BASE_HEADER)]
                event_type, timestamp_format, event_time, issues, blocking = inspect_row(
                    payload, hint, catalogue, price_reference,
                )
                timestamps[timestamp_format] += 1
                if event_time is not None and (oldest is None or event_time < oldest):
                    oldest = event_time
                if EVENT_ID.fullmatch(payload[0]):
                    # The completed batch gives us file sequence and record
                    # order for selecting a reference. Arrival order in the
                    # live feed can differ and needs its own conflict policy.
                    first = original_payload.get(payload[0])
                    if first is None:
                        original_payload[payload[0]] = payload
                    elif first == payload:
                        issues.append("identical_payload_repeat")
                    else:
                        blocking.append("conflicting_event_id")
                        conflicting_ids.add(payload[0])

            # Findings can overlap. The outcomes below are exclusive, so a
            # malformed copy appears in quarantine and adds zero to accepted
            # events or to the count of valid repeats.
            for issue in issues + blocking:
                findings[issue] += 1
                if event_type == "purchase":
                    purchase_findings[issue] += 1
                finding_examples.setdefault(issue, {"file": path.name, "data_record": index})
            if blocking:
                outcome = "quarantined"
                quarantine_reasons[blocking[0]] += 1
            elif "identical_payload_repeat" in issues:
                outcome = "repeat"
            else:
                assert event_type is not None
                outcome = "accepted"
                accepted_types[event_type] += 1
            outcomes[outcome] += 1
            outcomes_by_event_type[event_type or "unclassified"][outcome] += 1
            file_outcomes[outcome] += 1

        if oldest is not None and previous_oldest is not None and oldest < previous_oldest:
            non_monotonic_oldest_files += 1
        previous_oldest = oldest
        file_results.append({"file": path.name, "rows": len(rows), "outcomes": dict(file_outcomes)})
    if sum(outcomes.values()) != sum(expected.values()):
        raise ValueError("Row outcomes do not reconcile")

    return {
        "files": len(paths),
        "source_rows": sum(expected.values()),
        "outcomes": dict(outcomes),
        "quarantine_primary_reasons": dict(quarantine_reasons),
        "file_layouts": dict(layouts),
        "files_with_older_minimum_than_previous": non_monotonic_oldest_files,
        "field_counts": dict(sorted(widths.items())),
        "event_time_formats": dict(timestamps),
        "accepted_event_types": dict(accepted_types),
        "outcomes_by_event_type": {
            event_type: dict(counts) for event_type, counts in outcomes_by_event_type.items()
        },
        "findings": dict(findings),
        "purchase_rows_by_finding": dict(purchase_findings),
        "conflicting_ids": len(conflicting_ids),
        "products_with_corroborated_price": len(price_reference),
        "first_source_location_by_finding": finding_examples,
        "per_file": file_results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_dir", type=Path)
    parser.add_argument("generator_log", type=Path)
    args = parser.parse_args()
    print(json.dumps(profile(args.input_dir, args.generator_log), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
