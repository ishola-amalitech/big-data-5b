# Milestone 3 pipeline verification

These checks compare the live pipeline outputs against the expected counts in
[the feed diagnosis](../data_findings.md#row-reconciliation). Both stages used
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

The category totals checked here are queries over the stored raw events.
The published scoreboard, late-arrival policy, and Finance comparison are
pending. Landed-to-queryable freshness will be measured in Milestone 4.
