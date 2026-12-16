# Close the live reporting day at noon UTC the following day

- Status: Accepted for the lab
- Date: 2026-12-16
- Owner: Streaming pipeline maintainer

## Decision

Count purchases on the UTC day of the event. Update a prior day's
scoreboard when the event is admitted before noon UTC on the following
day. At noon or later, retain the event in the raw store and expose it in
`shopper.scoreboard_reconciliation` with `closed_reporting_day`. Finance
can use those rows during reconciliation. Events with a future event
timestamp at admission go to the same reconciliation view with a separate
reason.

Admission time is recorded when the raw store queues the accepted event,
inside its PostgreSQL transaction. Historical rows added by the initial
migration use their recorded raw batch start as the available admission
proxy. The scoreboard uses an explicit cutoff before stateful processing.
Spark's 12-hour watermark lets it retire completed one-day windows as event
time advances. A quiet feed leaves the existing state in place until new
event time advances the watermark.

## Evidence and alternatives

The ten-minute normal `cohort_1` sample contained 15,076 valid unique
events, including 434 purchases, after offline reconciliation. Using the
file timestamp as a proxy for arrival, these candidates would have
excluded the following numbers from their live day.

| Grace after UTC midnight | All events excluded | Purchases excluded |
| --- | ---: | ---: |
| None | 44 | 1 |
| 30 minutes | 44 | 1 |
| 6 hours | 44 | 1 |
| 12 hours | 0 | 0 |
| 24 hours | 0 | 0 |

Twelve hours was the shortest tested grace that kept all sampled purchases
using that clock. Twenty-four hours provided no added coverage in this run
and would hold more reporting windows open. Keeping every day open would
allow indefinite changes to past totals and increase state over time.
The single prior-day purchase makes this a lab decision with limited
evidence about production arrival patterns.

## Consequences

PostgreSQL keeps raw events after the live cutoff. The analytics operator
checks the reconciliation view whenever Finance identifies a missing
purchase. Compare using the same UTC day and population. A later revision
must use a new scoreboard generation and checkpoint when the change is
incompatible with existing Spark state. Keep the previous generation
available until the replacement reconciles with the event store.

This grace period governs which day a purchase can update. The 30-second
landed-to-queryable target is measured separately.
