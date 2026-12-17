"""Measure a Fashion purchase-to-cart ratio in comparable event-time windows."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from fractions import Fraction
from typing import TYPE_CHECKING

from jobs.freshness_alert import FRESHNESS_LIMIT_SECONDS

if TYPE_CHECKING:
    from psycopg import Connection

CHECK_INTERVAL_SECONDS = 60
CURRENT_WINDOW = timedelta(minutes=5)
BASELINE_WINDOW = timedelta(minutes=15)
CURRENT_MIN_CARTS = 20
BASELINE_MIN_CARTS = 60
BASELINE_MIN_PURCHASES = 10


@dataclass(frozen=True)
class ConversionSample:
    baseline_from: datetime
    current_from: datetime
    current_to: datetime
    current_carts: int
    current_purchases: int
    baseline_carts: int
    baseline_purchases: int

    @property
    def current_ratio(self) -> Fraction | None:
        return Fraction(self.current_purchases, self.current_carts) if self.current_carts else None

    @property
    def baseline_ratio(self) -> Fraction | None:
        return Fraction(self.baseline_purchases, self.baseline_carts) if self.baseline_carts else None

    @property
    def sufficient(self) -> bool:
        return (
            self.current_carts >= CURRENT_MIN_CARTS and self.baseline_carts >= BASELINE_MIN_CARTS
            and self.baseline_purchases >= BASELINE_MIN_PURCHASES
        )

    def transition(self, active_baseline: Fraction | None) -> str | None:
        if not self.sufficient:
            return None
        current = Fraction(self.current_purchases, self.current_carts)
        baseline = Fraction(self.baseline_purchases, self.baseline_carts)
        difference = baseline - current
        if active_baseline is not None:
            return "conversion_clear" if active_baseline - current <= Fraction(5, 100) else None
        if difference >= Fraction(10, 100) and current <= baseline * Fraction(70, 100):
            return "conversion_drop"
        return None

    def evidence(self) -> dict[str, str | int | float | None]:
        current = self.current_ratio
        baseline = self.baseline_ratio
        return {
            "category": "Fashion", "baseline_from": self.baseline_from.isoformat(),
            "current_from": self.current_from.isoformat(), "current_to": self.current_to.isoformat(),
            "current_carts": self.current_carts, "current_purchases": self.current_purchases,
            "baseline_carts": self.baseline_carts, "baseline_purchases": self.baseline_purchases,
            "current_pct": round(float(current) * 100, 2) if current is not None else None,
            "baseline_pct": round(float(baseline) * 100, 2) if baseline is not None else None,
        }

    def message(self, active_baseline: Fraction | None) -> str:
        evidence = self.evidence()
        if active_baseline is None:
            action = "Check that the fashion discount applies at checkout. Review checkout errors and payment failures."
        else:
            action = (
                "The purchase-to-cart ratio is back within five percentage points "
                f"of the {float(active_baseline):.1%} alert baseline."
            )
        return (
            "Fashion purchases per cart addition\n"
            f"Recent {self.current_purchases / self.current_carts:.1%} ({self.current_purchases} purchases / "
            f"{self.current_carts} cart additions), {evidence['current_from']} to {evidence['current_to']}.\n"
            f"Baseline {self.baseline_purchases / self.baseline_carts:.1%} ({self.baseline_purchases} purchases / "
            f"{self.baseline_carts} cart additions), {evidence['baseline_from']} to {evidence['current_from']}.\n"
            f"{action}\n"
        )


def feed_is_fresh(recent_age: float | None, oldest_pending: float | None, visibility_checked: bool) -> bool:
    return (
        visibility_checked and recent_age is not None and recent_age <= FRESHNESS_LIMIT_SECONDS
        and (oldest_pending is None or oldest_pending <= FRESHNESS_LIMIT_SECONDS)
    )


def measure_fashion(database: Connection, feed: str, observed_at: datetime) -> ConversionSample:
    # Leave the newest 30 seconds out of both windows so recently landed
    # files have the same allowance as they do in the freshness monitor.
    current_to = observed_at - timedelta(seconds=FRESHNESS_LIMIT_SECONDS)
    current_from = current_to - CURRENT_WINDOW
    baseline_from = current_from - BASELINE_WINDOW
    counts = database.execute("""
        WITH bounds AS (SELECT %s::timestamptz AS boundary)
        SELECT count(*) FILTER (WHERE event_time >= boundary AND event_type = 'add_to_cart'),
               count(*) FILTER (WHERE event_time >= boundary AND event_type = 'purchase'),
               count(*) FILTER (WHERE event_time < boundary AND event_type = 'add_to_cart'),
               count(*) FILTER (WHERE event_time < boundary AND event_type = 'purchase')
        FROM shopper.scoreboard_input CROSS JOIN bounds
        WHERE feed_id = %s AND category = 'Fashion' AND exclusion_reason IS NULL
          AND event_type IN ('add_to_cart', 'purchase')
          AND event_time >= %s AND event_time < %s
    """, (current_from, feed, baseline_from, current_to)).fetchone()
    if counts is None:
        raise RuntimeError("Fashion conversion query returned no aggregate")
    return ConversionSample(baseline_from, current_from, current_to, *counts)


def publish_status(feed: str, status: str, checked_at: datetime, sample: ConversionSample | None = None) -> None:
    import psycopg

    counts = (
        (sample.current_carts, sample.current_purchases, sample.baseline_carts, sample.baseline_purchases)
        if sample is not None else (None, None, None, None)
    )
    with psycopg.connect(autocommit=True, connect_timeout=3, options="-c statement_timeout=2000") as connection:
        connection.execute("""
            INSERT INTO shopper.fashion_conversion_status AS saved (
                feed_id, checked_at, status, current_carts, current_purchases, baseline_carts, baseline_purchases
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (feed_id) DO UPDATE SET checked_at = EXCLUDED.checked_at, status = EXCLUDED.status,
                current_carts = EXCLUDED.current_carts, current_purchases = EXCLUDED.current_purchases,
                baseline_carts = EXCLUDED.baseline_carts, baseline_purchases = EXCLUDED.baseline_purchases
            WHERE saved.checked_at <= EXCLUDED.checked_at
        """, (feed, checked_at, status, *counts))
