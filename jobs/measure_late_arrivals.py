"""Compare daily grace periods using a completed generator sample."""

import argparse
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jobs.profile_feed import EVENT_ID, corroborate_prices, generator_counts, inspect_row, product_catalogue, read_file


def measure(directory: Path, log: Path) -> dict[str, object]:
    expected = generator_counts(log)
    deliveries = [(path, *read_file(path)) for path in sorted(directory.glob("events_*.csv"))]
    if {path.name: len(rows) for path, _, _, rows in deliveries} != expected:
        raise ValueError("CSV filenames or row counts differ from the generator log")

    catalogue = product_catalogue()
    prices = corroborate_prices(deliveries, catalogue)
    observed_ids: set[str] = set()
    accepted: Counter[str] = Counter()
    prior_day: Counter[str] = Counter()
    candidates = (0, 30, 360, 720, 1440)
    excluded: dict[int, Counter[str]] = {minutes: Counter() for minutes in candidates}
    for path, layout, width, rows in deliveries:
        if layout == "unsupported_header":
            continue
        # This timestamp is a generator-clock proxy. The running scoreboard
        # uses PostgreSQL admission time to close each reporting day.
        stamp = path.stem.rsplit("_", 1)[-1]
        arrival = datetime.strptime(stamp, "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
        for row in rows:
            if len(row) != width or not EVENT_ID.fullmatch(row[0]) or row[0] in observed_ids:
                continue
            observed_ids.add(row[0])
            event_type, _, event_time, _, blocking = inspect_row(row[:12], arrival, catalogue, prices)
            if blocking or event_type is None or event_time is None:
                continue
            accepted[event_type] += 1
            if event_time.date() < arrival.date():
                prior_day[event_type] += 1
            day_end = event_time.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
            for minutes in candidates:
                if arrival >= day_end + timedelta(minutes=minutes):
                    excluded[minutes][event_type] += 1
    return {
        "accepted_events": sum(accepted.values()),
        "accepted_purchases": accepted["purchase"],
        "prior_day_events": sum(prior_day.values()),
        "prior_day_purchases": prior_day["purchase"],
        "grace_after_utc_day_end": {
            minutes: {"events": sum(counts.values()), "purchases": counts["purchase"]}
            for minutes, counts in excluded.items()
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("generator_log", type=Path)
    args = parser.parse_args()
    print(json.dumps(measure(args.input, args.generator_log), indent=2))


if __name__ == "__main__":
    main()
