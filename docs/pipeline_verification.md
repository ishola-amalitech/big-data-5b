# Milestone 3 pipeline verification

These checks compare the live pipeline outputs against the expected counts in
[the feed diagnosis](../data_findings.md#row-reconciliation). The stages used
the saved ten-minute `cohort_1` run in `landing/milestone-2-20261216T103724Z/`
and the supplied Compose stack. See the [README](../README.md) for the job
commands. Run logs and generated inputs stay local.

## Stage 1 · Streaming validation

On 2026-12-16, Spark Structured Streaming processed the ten-minute sample
on the Compose container capped at 2 CPUs and 4 GiB. The validation output
contained 15,639 rows from 200 files, each with a distinct filename and line
number. Field validation passed 15,254 rows and quarantined 385. The nine
validation reason counts matched the offline profile once the 50 primary
event-ID conflicts were reserved for the database write stage.

The 440 purchase rows that passed field validation include the 434 expected
unique purchases, five valid repeats, and one conflicting payload. In a
separate live probe, Spark read a headerless event delivered
after the query started and normalized `checkout` and its `GHp` amount.
The validation and verification logs are under
`work/logs/stage1-final-20261216T134128Z*`.

## Stage 2 · PostgreSQL writes and replay

The ten-minute sample produced 15,076 stored unique events, including 434
purchases, plus receipts for 435 quarantined rows and 128 valid repeats.
The ordinary restart left the database results unchanged. The generator's
replay resent 100 files containing 7,743 rows. Each replay file was a
byte-for-byte copy with a new name. It added 7,525 repeat receipts and 218
quarantine receipts, with zero new accepted events. An independent
comparison matched all 15,076 stored IDs and their UTC reporting day,
category, and event type to the original CSV feed after the replay.

In an isolated recovery test, Spark failed immediately after its database
commit and before the checkpoint recorded batch completion. The same
checkpoint retried the batch and finished with one raw event and one receipt.
Another integration check forced a database write error and verified that
the transaction left no partial rows. Local evidence is under
`work/logs/stage2-20261216T140436Z*`.

## Stage 3 · Category scoreboard and late arrivals

The [late-data decision](../decisions/003-late-data.md) records the cutoff
comparison and why the lab uses noon UTC the day after an event. To
reproduce the measurement from the saved files:

```bash
uv run --locked python -m jobs.measure_late_arrivals \
  landing/milestone-2-20261216T103724Z \
  work/logs/milestone-2-20261216T103724Z/generator.log
```

The scoreboard checkpoint was built from the existing PostgreSQL event
store with Spark limited to 2 CPUs and 4 GiB. The original run has 434
purchases in `raw_events`. The archived events were first loaded into
PostgreSQL at about 14:04 UTC. By then, the previous day had closed for
44 events, including one purchase. Those events remain in
`scoreboard_reconciliation`. The resulting scoreboard matched a direct
SQL aggregation of the eligible raw events in all four category groups.

| UTC day | Category | Views | Cart additions | Purchases |
| --- | --- | ---: | ---: | ---: |
| 2026-12-16 | Appliances | 2,915 | 434 | 114 |
| 2026-12-16 | Fashion | 2,889 | 457 | 94 |
| 2026-12-16 | Groceries | 2,946 | 459 | 92 |
| 2026-12-16 | Phones and Accessories | 3,912 | 587 | 133 |

A separate live query used the one-minute trigger and controlled admission
times. An out-of-order purchase admitted just before noon raised the previous
day's count from one to two. Purchases admitted exactly at noon and after
noon stayed in raw events and reconciliation. The previous day stayed at
two when a valid current-day purchase published. PostgreSQL publication
timestamps were 47.0 seconds apart from the startup batch to the next
publication and 60.0 seconds apart for the following publication. The
fixtures controlled the late-data clock. These intervals describe scoreboard
publishing cadence on the 2 CPU, 4 GiB Compose container.

After publication, the generator replayed 100 files with 7,743 rows. The
raw writer recorded 7,525 repeats and 218 quarantined rows. The replay
added zero accepted events and zero outbox entries. The scoreboard
restarted with the original checkpoint, and all four category groups
matched their pre-replay values. An isolated database check also confirmed
that repeated and stale scoreboard revisions preserve the latest totals
and that a different checkpoint cannot reuse the generation.

The cutoff comparison, live test, and replay logs are under
`work/logs/stage3-20261216T142616Z*`.

An independent Finance extract for the same day and population is still
needed for an exact Finance comparison. Landed-to-queryable freshness will
be measured in Milestone 4.
