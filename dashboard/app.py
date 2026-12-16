"""Show Kloud Kart's published category scoreboard."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timezone
from html import escape
from pathlib import Path

import altair as alt
import psycopg
import streamlit as st

from dashboard import scoreboard

METRICS = ("Views", "Cart additions", "Purchases")
REASONS = {
    "closed_reporting_day": "Arrived after the reporting day closed",
    "future_event_time": "Event time later than admission",
}


def format_utc(timestamp: datetime) -> str:
    return timestamp.astimezone(timezone.utc).strftime("%d %b %Y · %H:%M:%S UTC")


def category_chart(records: list[dict[str, str | int]], metric: str) -> alt.Chart:
    labels = [str(row["Category"]) for row in records]
    return (
        alt.Chart(alt.Data(values=records))
        .mark_bar(color="#096b59", cornerRadiusEnd=5, size=22)
        .encode(
            x=alt.X(
                f"{metric}:Q", title=metric,
                axis=alt.Axis(tickMinStep=1, gridColor="#e8efec", labelColor="#39564e", domain=False),
            ),
            y=alt.Y(
                "Category:N", sort=labels, title=None,
                axis=alt.Axis(labelLimit=240, labelColor="#39564e", ticks=False, domain=False),
            ),
            tooltip=["Category:N", alt.Tooltip(f"{metric}:Q", format=",d")],
        )
        .properties(height=max(110, len(labels) * 45))
    )


def render_table(label: str, headers: tuple[str, ...], rows: Iterable[tuple[str | int, ...]]) -> None:
    heading = "".join(f'<th scope="col">{escape(name)}</th>' for name in headers)
    body: list[str] = []
    for row in rows:
        cells = "".join(
            f'<td class="number">{value:,}</td>' if isinstance(value, int) else f"<td>{escape(value)}</td>"
            for value in row
        )
        body.append(f"<tr>{cells}</tr>")
    st.html(
        f'<div class="scoreboard-table" tabindex="0">'
        f'<table aria-label="{escape(label)}"><thead><tr>{heading}</tr></thead>'
        f'<tbody>{"".join(body)}</tbody></table></div>'
    )


@st.fragment(run_every=15)
def render_dashboard() -> None:
    try:
        with scoreboard.connect() as connection:
            available_runs = scoreboard.publications(connection)
            if not available_runs:
                st.info("The scoreboard is waiting for its first publication.")
                return

            day_filter, category_filter, run_filter = st.columns([1.1, 1.1, 1.8])
            with run_filter:
                publication = st.selectbox(
                    "Feed and generation",
                    available_runs,
                    format_func=lambda item: f"{item[0]}  /  {item[1]}",
                )
            assert publication is not None

            with day_filter:
                day = st.selectbox(
                    "Reporting day (UTC)",
                    scoreboard.reporting_days(connection, publication),
                    format_func=lambda value: value.strftime("%d %b %Y"),
                )
            assert day is not None

            rows = scoreboard.category_totals(connection, publication, day)
            held = scoreboard.reconciliation_totals(connection, publication[0], day)
    except psycopg.errors.UndefinedTable:
        st.error("The scoreboard tables are missing. Apply the event store and scoreboard SQL first.")
        return
    except psycopg.Error:
        st.error("PostgreSQL is unavailable. Check the local database service and connection settings.")
        return

    categories = sorted({row.category for row in rows} | {row.category for row in held})
    with category_filter:
        category = st.selectbox(
            "Category", [None, *categories], format_func=lambda value: value or "All categories",
        )
    selected_rows = [row for row in rows if category is None or row.category == category]
    selected_held = [row for row in held if category is None or row.category == category]

    if selected_rows:
        published = max(row.published_at for row in selected_rows)
        st.caption(f"Last published {format_utc(published)}  ·  Checks for updates every 15 seconds")
    else:
        st.info("There are no published totals for this selection.")

    totals = (
        sum(row.views for row in selected_rows),
        sum(row.cart_additions for row in selected_rows),
        sum(row.purchases for row in selected_rows),
    )
    for column, label, total in zip(st.columns(3), METRICS, totals):
        column.metric(label, f"{total:,}" if selected_rows else "—", border=True)

    records = [
        {"Category": row.category, "Views": row.views,
         "Cart additions": row.cart_additions, "Purchases": row.purchases}
        for row in selected_rows
    ]
    detail, reconciliation = st.columns([2.3, 1], gap="large")
    with detail:
        st.subheader("Activity by category")
        if records:
            metric = st.segmented_control("Show on chart", METRICS, default="Purchases", key="chart_metric")
            st.altair_chart(category_chart(records, metric or "Purchases"), width="stretch", theme=None)
            render_table(
                "Published category counts", ("Category", *METRICS),
                ((row.category, row.views, row.cart_additions, row.purchases) for row in selected_rows),
            )
        else:
            st.caption("The chart and category breakdown will appear once totals are published.")

    with reconciliation:
        with st.container(border=True):
            st.subheader("Reconciliation")
            st.metric("Purchases held for review", f"{sum(row.purchases for row in selected_held):,}")
            if selected_held:
                st.caption("These raw events are outside the published totals for the selected day.")
                render_table(
                    "Reconciliation counts", ("Category", "Reason", "Events", "Purchases"),
                    (
                        (row.category, REASONS.get(row.reason, row.reason), row.events, row.purchases)
                        for row in selected_held
                    ),
                )
            else:
                st.caption("There are no reconciliation records for this selection.")


st.set_page_config(page_title="Kloud Kart | Shopper activity", layout="wide")
st.html(Path(__file__).with_name("style.css"))
st.html("""
<header class="scoreboard-header">
  <div class="scoreboard-brand"><span aria-hidden="true">K</span> Kloud Kart</div>
  <h1>Shopper activity</h1>
  <p>Daily views, cart additions, and purchases by category</p>
</header>
""")
render_dashboard()
