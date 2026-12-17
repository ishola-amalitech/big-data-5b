# Live Fashion conversion alert

The scoreboard tells Nana how many views, cart additions, and purchases
the sale is getting. The conversion alert tells her when purchases fall
relative to the number of cart additions and ingestion is fresh. Nana
and the on-call operator can use the alert to check whether the promotion
applies at checkout and look for checkout or payment failures while the
sale is still running.

## Signal and thresholds

The alert counts eligible, unique Fashion purchases and cart additions
from the same accepted events that feed the scoreboard. The signal is
**purchase events divided by cart-add events** by UTC event time. It
compares the most recent five-minute window with the preceding 15-minute
window. The recent window ends 30 seconds before the observation, and
both windows use inclusive starts and exclusive ends. Views, quarantined rows, repeats, and events
held for late-data reconciliation contribute zero to the ratio. These
are aggregate event counts. An individual shopper's purchase can follow
a cart addition in a different window, and the ratio can exceed 100%.

| Rule | Threshold |
| --- | --- |
| Evaluate | Once a minute while eligible for evaluation |
| Minimum sample | 20 recent carts, 60 baseline carts, and 10 baseline purchases |
| Open an incident | At least 30% below the baseline and at least 10 percentage points lower |
| Clear an incident | Within 5 percentage points of the baseline recorded when the alert opened, or higher |

Start the monitor before the promotion so the same feed covers both
windows. Treat these thresholds as pilot settings. They protect against
small denominators and keep ordinary fluctuations from sending repeated
emails. Use the counts and time windows in an alert to decide what to
check. The ratio alone cannot identify the cause of a drop.

## Freshness and delivery

The monitor requires a file with accepted events to have landed within
30 seconds and to be confirmed queryable. It skips the decision when an
observed file is overdue, when visibility fails, or when the feed is
quiet. A suppressed check leaves any active incident open. If freshness
recovers after a scheduled check was skipped, the next observer scan
can evaluate conversion without waiting out another minute.

Mailpit captures messages for `nana@kloudkart.test` and
`pipeline-on-call@kloudkart.test`. The email includes both ratios, the
underlying counts, and the UTC windows. The observer sends one opening
message and one recovery message while it remains running. After a
delivery failure, it recalculates at the next eligible check before
trying again. Restarting the monitor clears its in-memory incident
state. These addresses and Mailpit delivery are local lab evidence.

Use the [runbook](../runbook.md#fashion-conversion-alert) to enable the
feature and interpret its log entries. The same monitor publishes its
latest result per feed for the [Streamlit dashboard](http://127.0.0.1:8501).
The dashboard shows current and baseline counts, a drop or recovery
message, and whether the check is paused or out of date. It reads the
result for the selected feed regardless of the historical day or category
selected in the scoreboard. The panel refreshes with the scoreboard
every 15 seconds while open. Applying the conversion migration creates
the status table, and the dashboard connection stays read-only.

For an existing database, reapply `jobs/sql/002_scoreboard.sql` before
the conversion migration to pick up the feed-scoped reconciliation
lookup. Apply the migration during setup or a quiet period.

## Rehearsal method

Use an isolated feed and the normal Spark ingestion job. Deliver
controlled Fashion rows with timestamps inside each event-time window.
Start with 30 purchases and 60 cart additions in the baseline and 12
purchases and 24 cart additions in the recent window. Let the observer
confirm the initial 50% ratio. Hold a completed file outside the ready
directory until it becomes overdue, then ingest 56 more recent cart
additions. The measured ratio should be 15%, with no behaviour email
while the held file remains overdue. Release the file and verify the
opening email. Re-send the 56 carts in a renamed file and wait for
another evaluation to check that the ratio stays at 15% and the alert
is sent only once. Add 28 purchases to bring the recent ratio back to
50% and verify the recovery email.

## Verified live delivery

Run `fashion-alert-20261217T111538Z` on 2026-12-17 used a controlled
Fashion event stream and the local ingestion, database, and email paths.
The baseline stayed at **30 purchases / 60 cart additions (50%)**.

| UTC time | Observed result |
| --- | --- |
| 11:16:06 | Recent ratio was 12 purchases / 24 carts (50%). No conversion alert. |
| 11:17:06 | The additional carts were queryable. The overdue file suppressed the behaviour check. |
| 11:17:09 | Freshness recovered. Mailpit received one drop message for 12 purchases / 80 carts (15%). |
| 11:18:09 | The renamed delivery had 56 repeat receipts. The ratio stayed at 15% and no repeat email was sent. |
| 11:19:09 | Mailpit received one recovery message for 40 purchases / 80 carts (50%). |

Both conversion messages appeared in Mailpit with Nana and the on-call
operator's local addresses. The observer ended with zero pending files
and zero emails waiting. Local evidence is under
`work/logs/fashion-alert-20261217T111538Z*`, including the scenario driver,
observer log, and inbox check. The rehearsal demonstrates the decision and
delivery paths with controlled inputs. Thresholds for a real sale remain
unvalidated against historical promotion behaviour.

### Dashboard check

Run `fashion-panel-20261217T113806Z` also verified the stored dashboard
states: watching at 50%, paused while a file was overdue, drop at 15%,
and recovered at 50%. The dashboard's read-only query returned 12 of 80
recent purchases per cart addition against the 30 of 60 baseline at
11:39:35 UTC on 2026-12-17. The same query returned 40 of 80 and a
recovered state at 11:41:35 UTC. Mailpit still recorded one drop and one
recovery. The local `-dashboard-reader.log` and `-scenario.jsonl` under
`work/logs/fashion-panel-20261217T113806Z*` contain the checks.
