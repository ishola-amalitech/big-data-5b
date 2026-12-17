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
from jobs.freshness_alert import FRESHNESS_LIMIT_SECONDS, FreshnessAlert, MailpitDelivery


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


def observe(
    source: Path, feed: str, interval: float, seconds: float | None, alert_enabled: bool = False,
) -> None:
    seen: set[str] = set()
    pending: dict[str, Landing] = {}
    start = monotonic()
    emit("start", at=utc_now(), feed=feed, interval_seconds=interval, seconds=seconds)
    alert = FreshnessAlert()
    mail = MailpitDelivery()
    mailpit_unavailable = False
    database = None
    database_issue = None
    first_scan = True
    try:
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

            visibility_checked = not pending
            if pending:
                try:
                    if database is None:
                        database = psycopg.connect(
                            autocommit=True, connect_timeout=5,
                            options="-c statement_timeout=2000",
                        )
                        database.read_only = True
                    # Look up accepted receipts by the raw-event primary key.
                    # A join over the whole backlog can pick a plan that scans
                    # large parts of the raw table as the pending list grows.
                    results = database.execute("""
                        SELECT r.source_file, count(*),
                               count(*) FILTER (WHERE r.outcome = 'accepted'),
                               count(*) FILTER (WHERE r.outcome = 'accepted' AND EXISTS (
                                   SELECT 1 FROM shopper.raw_events AS e
                                   WHERE (e.feed_id, e.event_id, e.source_file, e.source_line) =
                                         (r.feed_id, r.event_id, r.source_file, r.source_line)
                               ))
                        FROM shopper.event_receipts AS r
                        WHERE r.feed_id = %s AND r.source_file = ANY(%s)
                        GROUP BY r.source_file
                    """, (feed, sorted(pending))).fetchall()
                except psycopg.errors.QueryCanceled:
                    if database_issue != "database_query_timeout":
                        emit("database_query_timeout", at=utc_now(), feed=feed)
                    database_issue = "database_query_timeout"
                    results = []
                except (psycopg.OperationalError, psycopg.InterfaceError):
                    if database is not None:
                        database.close()
                        database = None
                    if database_issue != "database_unavailable":
                        emit("database_unavailable", at=utc_now(), feed=feed)
                    database_issue = "database_unavailable"
                    results = []
                else:
                    visibility_checked = True
                    if database_issue is not None:
                        emit("database_recovered", at=utc_now(), feed=feed)
                    database_issue = None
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
            if alert_enabled:
                oldest = min(pending, key=lambda file: pending[file].tick, default=None)
                wait = None if oldest is None else monotonic() - pending[oldest].tick
                transition = alert.update(wait, visibility_checked)
                if transition:
                    at = utc_now()
                    emit(
                        transition, at=at, feed=feed, threshold_seconds=FRESHNESS_LIMIT_SECONDS,
                        pending_files=len(pending), oldest_file=oldest,
                        oldest_preexisting=None if oldest is None else pending[oldest].preexisting,
                        observed_wait_seconds=None if wait is None else round(wait, 3),
                    )
                    mail.enqueue(transition, feed, at, len(pending), oldest, wait)
                sent, delivered = mail.flush()
                for subject in sent:
                    emit("mailpit_delivered", at=utc_now(), feed=feed, subject=subject)
                if not delivered and not mailpit_unavailable:
                    emit("mailpit_unavailable", at=utc_now(), feed=feed)
                mailpit_unavailable = not delivered
            first_scan = False
            if seconds is None:
                sleep(interval)
                continue
            remaining = seconds - (monotonic() - start)
            if remaining <= 0:
                break
            sleep(min(interval, remaining))
    except KeyboardInterrupt:
        pass
    finally:
        if database is not None:
            database.close()

    for file, landing in sorted(pending.items()):
        emit(
            "pending", file=file, landed_at=landing.at, rows=landing.rows,
            observed_wait_seconds=round(monotonic() - landing.tick, 3),
            preexisting=landing.preexisting,
        )
    emit("end", at=utc_now(), files=len(seen), pending=len(pending), emails_waiting=len(mail.pending))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--feed", required=True)
    parser.add_argument("--interval", type=float, default=1)
    duration = parser.add_mutually_exclusive_group()
    duration.add_argument("--seconds", type=float)
    duration.add_argument("--watch", action="store_true")
    parser.add_argument("--alert", action="store_true", help="Send freshness alerts and recovery to Mailpit")
    args = parser.parse_args()
    seconds = None if args.watch else (60.0 if args.seconds is None else args.seconds)
    valid_interval = 0 < args.interval < float("inf")
    if not args.source.is_dir() or not valid_interval or (
        seconds is not None and not args.interval <= seconds < float("inf")
    ):
        parser.error("Use an existing source directory and a positive interval and duration")
    observe(args.source, args.feed, args.interval, seconds, alert_enabled=args.alert)


if __name__ == "__main__":
    main()
