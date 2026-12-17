"""Read published scoreboard rows and late-event reconciliation counts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone

import psycopg
from psycopg import Connection, IsolationLevel
from psycopg.rows import TupleRow

Publication = tuple[str, str]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class CategoryTotal:
    category: str
    views: int
    cart_additions: int
    purchases: int
    published_at: datetime


@dataclass(frozen=True)
class ReconciliationTotal:
    category: str
    reason: str
    events: int
    purchases: int


@dataclass(frozen=True)
class FashionConversion:
    checked_at: datetime
    status: str
    current_carts: int | None
    current_purchases: int | None
    baseline_carts: int | None
    baseline_purchases: int | None


def connect() -> Connection[TupleRow]:
    """Take one consistent, read-only snapshot on each dashboard refresh."""
    connection = psycopg.connect(connect_timeout=4, application_name="kloudkart_dashboard")
    connection.read_only = True
    connection.isolation_level = IsolationLevel.REPEATABLE_READ
    return connection


def publications(connection: Connection[TupleRow]) -> list[Publication]:
    return [
        (feed_id, generation)
        for feed_id, generation in connection.execute("""
            SELECT feed_id, generation
            FROM shopper.category_scoreboard
            GROUP BY feed_id, generation
            ORDER BY max(published_at) DESC, feed_id, generation
        """).fetchall()
    ]


def reporting_days(connection: Connection[TupleRow], publication: Publication) -> list[date]:
    # Include days with only reconciliation records, so an entirely excluded
    # day is still visible in the dashboard's date selector.
    return [
        day
        for (day,) in connection.execute("""
            SELECT event_day FROM shopper.category_scoreboard
            WHERE feed_id = %s AND generation = %s
            UNION
            SELECT event_day FROM shopper.scoreboard_reconciliation WHERE feed_id = %s
            ORDER BY event_day DESC
        """, (*publication, publication[0])).fetchall()
    ]


def category_totals(
    connection: Connection[TupleRow], publication: Publication, day: date,
) -> list[CategoryTotal]:
    return [
        CategoryTotal(*row)
        for row in connection.execute("""
            SELECT category, views, cart_additions, purchases, published_at
            FROM shopper.category_scoreboard
            WHERE feed_id = %s AND generation = %s AND event_day = %s
            ORDER BY category
        """, (*publication, day)).fetchall()
    ]


def reconciliation_totals(
    connection: Connection[TupleRow], feed_id: str, day: date,
) -> list[ReconciliationTotal]:
    return [
        ReconciliationTotal(*row)
        for row in connection.execute("""
            SELECT category, exclusion_reason, count(*),
                   count(*) FILTER (WHERE event_type = 'purchase')
            FROM shopper.scoreboard_reconciliation
            WHERE feed_id = %s AND event_day = %s
            GROUP BY category, exclusion_reason
            ORDER BY category, exclusion_reason
        """, (feed_id, day)).fetchall()
    ]


def fashion_conversion(connection: Connection[TupleRow], feed_id: str) -> FashionConversion | None:
    # A deployment can show the scoreboard before installing the optional
    # alert migration. Keep that dashboard usable while it is being upgraded.
    relation = connection.execute("SELECT to_regclass('shopper.fashion_conversion_status')").fetchone()
    if not relation or relation[0] is None:
        return None
    row = connection.execute("""
        SELECT checked_at, status, current_carts, current_purchases, baseline_carts, baseline_purchases
        FROM shopper.fashion_conversion_status WHERE feed_id = %s
    """, (feed_id,)).fetchone()
    return FashionConversion(*row) if row else None
