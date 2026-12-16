"""Observe complete source files and their independently queryable receipts."""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic, sleep

import psycopg

from jobs.feed_schema import BASE_HEADER, EXPERIMENT_HEADER


@dataclass(frozen=True)
class Landing:
    at: str
    tick: float
    rows: int
    preexisting: bool


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def expected_rows(path: Path) -> int:
    with path.open(newline="", encoding="utf-8") as stream:
        records = csv.reader(stream)
        first_record = next(records, None)
        if first_record is None:
            return 0
        first = tuple(first_record)
        # Mirror the validator's header handling, including headerless files.
        header = first in (BASE_HEADER, EXPERIMENT_HEADER) or any(
            field.strip() in ("event_id", "event_time") for field in first
        )
        return int(not header) + sum(1 for _ in records)


def emit(kind: str, **fields: object) -> None:
    print(json.dumps({"kind": kind, **fields}), flush=True)


def observe(source: Path, feed: str, interval: float, seconds: float) -> None:
    seen: set[str] = set()
    pending: dict[str, Landing] = {}
    start = monotonic()
    emit("start", at=utc_now(), feed=feed, interval_seconds=interval, seconds=seconds)
    with psycopg.connect(autocommit=True, connect_timeout=5) as database:
        database.read_only = True
        first_scan = True
        while True:
            for path in sorted(source.glob("events_*.csv")):
                if path.name in seen or path.with_name(f".{path.name}.partial").exists():
                    continue
                # The matching marker disappears when the supplied generator
                # has finished copying or atomically renaming the source.
                at, tick = utc_now(), monotonic()
                rows = expected_rows(path)
                seen.add(path.name)
                emit("landed", file=path.name, observed_at=at, rows=rows, preexisting=first_scan)
                if rows:
                    pending[path.name] = Landing(at, tick, rows, first_scan)
                else:
                    emit("empty", file=path.name, observed_at=at)

            if pending:
                results = database.execute("""
                    SELECT r.source_file, count(*),
                           count(*) FILTER (WHERE r.outcome = 'accepted'),
                           count(e.event_id) FILTER (WHERE r.outcome = 'accepted')
                    FROM shopper.event_receipts AS r
                    LEFT JOIN shopper.raw_events AS e
                      ON (e.feed_id, e.event_id, e.source_file, e.source_line) =
                         (r.feed_id, r.event_id, r.source_file, r.source_line)
                    WHERE r.feed_id = %s AND r.source_file = ANY(%s)
                    GROUP BY r.source_file
                """, (feed, sorted(pending))).fetchall()
                observed_at, tick = utc_now(), monotonic()
                for file, receipts, accepted, visible in results:
                    landing = pending[file]
                    if receipts > landing.rows:
                        raise ValueError(f"More receipts than source records for {file}")
                    if receipts == landing.rows and accepted == visible:
                        emit(
                            "queryable", file=file, landed_at=landing.at, observed_at=observed_at,
                            rows=receipts, accepted=accepted,
                            latency_seconds=None if landing.preexisting else round(tick - landing.tick, 3),
                        )
                        del pending[file]
            first_scan = False
            remaining = seconds - (monotonic() - start)
            if remaining <= 0:
                break
            sleep(min(interval, remaining))

    for file, landing in sorted(pending.items()):
        emit(
            "pending", file=file, landed_at=landing.at, rows=landing.rows,
            observed_wait_seconds=round(monotonic() - landing.tick, 3),
            preexisting=landing.preexisting,
        )
    emit("end", at=utc_now(), files=len(seen), pending=len(pending))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--feed", required=True)
    parser.add_argument("--interval", type=float, default=1)
    parser.add_argument("--seconds", type=float, default=60)
    args = parser.parse_args()
    if not args.source.is_dir() or not 0 < args.interval <= args.seconds < float("inf"):
        parser.error("Use an existing source directory and a positive interval and duration")
    observe(args.source, args.feed, args.interval, args.seconds)


if __name__ == "__main__":
    main()
