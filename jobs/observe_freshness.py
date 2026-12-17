"""Observe complete source files and their independently queryable receipts."""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path
from time import monotonic, sleep

import psycopg

from jobs.conversion_alert import (
    CHECK_INTERVAL_SECONDS, ConversionSample, feed_is_fresh, measure_fashion, publish_status,
)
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


def record_conversion(feed: str, status: str, sample: ConversionSample | None = None) -> None:
    try:
        publish_status(feed, status, datetime.now(timezone.utc), sample)
    except psycopg.Error:
        # The optional dashboard write must not prevent the Mailpit alert.
        emit("conversion_status_unavailable", at=utc_now(), feed=feed)


def observe(
    source: Path, feed: str, interval: float, seconds: float | None, alert_enabled: bool = False,
    conversion_enabled: bool = False,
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
    latest_verified_landing: float | None = None
    active_baseline: Fraction | None = None
    conversion_skipped = False
    next_conversion_check = start
    conversion_mail = MailpitDelivery()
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
                        if conversion_enabled and accepted and not landing.preexisting:
                            latest_verified_landing = max(latest_verified_landing or landing.tick, landing.tick)
                        del pending[file]
            oldest = min(pending, key=lambda file: pending[file].tick, default=None)
            tick = monotonic()
            wait = None if oldest is None else tick - pending[oldest].tick
            if alert_enabled:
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
            if conversion_enabled:
                recent_age = float("inf") if latest_verified_landing is None else tick - latest_verified_landing
                if database is None or not feed_is_fresh(recent_age, wait, visibility_checked):
                    if not conversion_skipped:
                        emit("conversion_skipped", at=utc_now(), feed=feed, reason="freshness_unconfirmed")
                        record_conversion(feed, "paused")
                    conversion_skipped = True
                elif tick >= next_conversion_check:
                    next_conversion_check = tick + CHECK_INTERVAL_SECONDS
                    conversion_skipped = False
                    try:
                        sample = measure_fashion(database, feed, datetime.now(timezone.utc))
                    except (psycopg.errors.QueryCanceled, psycopg.OperationalError, psycopg.InterfaceError):
                        emit("conversion_skipped", at=utc_now(), feed=feed, reason="database_check_failed")
                        record_conversion(feed, "paused")
                    else:
                        elapsed = monotonic() - tick
                        if feed_is_fresh(recent_age + elapsed, None if wait is None else wait + elapsed, True):
                            at = utc_now()
                            emit("conversion_sample", at=at, feed=feed, **sample.evidence())
                            change = sample.transition(active_baseline)
                            status = "watching"
                            if not sample.sufficient:
                                status = "insufficient"
                            elif change == "conversion_clear":
                                status = "recovered"
                            elif change == "conversion_drop" or active_baseline is not None:
                                status = "drop"
                            if change:
                                title = (
                                    "Fashion conversion drop" if change == "conversion_drop"
                                    else "Fashion conversion recovered"
                                )
                                conversion_mail.enqueue_message(
                                    f"{title} | {feed}", sample.message(active_baseline),
                                    sender="sale-monitor@kloudkart.test",
                                    recipients="nana@kloudkart.test, pipeline-on-call@kloudkart.test",
                                )
                                sent, delivered = conversion_mail.flush()
                                if delivered:
                                    active_baseline = sample.baseline_ratio if change == "conversion_drop" else None
                                    emit(change, at=at, feed=feed, **sample.evidence())
                                    emit("mailpit_delivered", at=utc_now(), feed=feed, subject=sent[0])
                                else:
                                    # Recalculate before retrying a shopper signal.
                                    conversion_mail.pending.clear()
                                    emit("conversion_delivery_failed", at=utc_now(), feed=feed)
                            record_conversion(feed, status, sample)
                        else:
                            emit("conversion_skipped", at=utc_now(), feed=feed, reason="freshness_expired_during_check")
                            record_conversion(feed, "paused")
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
    parser.add_argument(
        "--conversion-alert", action="store_true", help="Send live Fashion conversion alerts to Mailpit",
    )
    args = parser.parse_args()
    seconds = None if args.watch else (60.0 if args.seconds is None else args.seconds)
    valid_interval = 0 < args.interval < float("inf")
    if not args.source.is_dir() or not valid_interval or (
        seconds is not None and not args.interval <= seconds < float("inf")
    ):
        parser.error("Use an existing source directory and a positive interval and duration")
    observe(
        args.source, args.feed, args.interval, seconds,
        alert_enabled=args.alert, conversion_enabled=args.conversion_alert,
    )


if __name__ == "__main__":
    main()
