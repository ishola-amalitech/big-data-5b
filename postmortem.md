# Ingestion interruption during a PostgreSQL write

- Date: 2026-12-17
- Environment: Isolated `cohort_1` lab rehearsal
- Run: `m6-drills-20261217T091555Z`
- Owner: Streaming pipeline maintainer

## Summary and impact

The rehearsal stopped the streaming writer while PostgreSQL held an open
transaction for ingestion batch 1. Files kept landing. PostgreSQL rolled
back the incomplete write and Spark replayed the batch after a restart
from the original checkpoint.

Raw freshness recovered 45.355 seconds after the kill. During that
interval, 15 files containing 1,176 rows
landed. Eight files exceeded the 30-second landing-to-queryable target.
The oldest affected file took 51.190 seconds to become queryable.
Already committed events stayed available. New events could be missing
from Nana's category counts until ingestion and scoreboard publication
caught up. The Mailpit clear measured raw query visibility. The scoreboard
was reconciled separately at a known outbox sequence boundary.

## Timeline in UTC

| Time | What happened |
| --- | --- |
| 09:16:22.544 | The oldest affected file was observed landing. |
| 09:16:29.122 | The harness confirmed batch 1 had entered its write transaction. That batch held two files and its Spark offset had been recorded. |
| 09:16:29.388 | The harness killed the isolated ingestion process. |
| 09:16:30.015 | The database still showed the prior batch's 106 receipts from one file. Spark had no completion record for batch 1. |
| 09:16:52.618 | The observer raised the freshness warning after the oldest file had waited 30.073 seconds. Eleven files were pending. |
| 09:16:52.625 | The observer recorded delivery to Mailpit. |
| 09:16:53.036 | Ingestion was restarted with the same feed, ready directory, and checkpoint. |
| 09:17:13.734 | The oldest affected file became queryable. |
| 09:17:14.743 | The observer cleared the incident with zero pending files. |
| 09:17:14.748 | The observer recorded the Mailpit recovery delivery. |
| 09:17:38.716 | The original scoreboard matched all seven expected groups at the recovery boundary, including 38 purchases. |

The freshness warning followed the kill by 23.230 seconds. The oldest
file had already been waiting for nearly seven seconds when the job was
killed, because the clock starts at file landing. Visibility recovered
22.125 seconds after the alert and 21.707 seconds after the restart was
submitted.

## Contributing factors

- The drill deliberately held a transaction open after its writes and
  stopped its writer before commit. The harness closed the isolated test
  database session to release the injected sleep.
- The feed continued landing files while ingestion was down. The drill
  held the restart until Mailpit had received the threshold warning so
  it could capture both alert transitions.
- The scoreboard publishes independently and consumes one outbox page per
  live trigger. Raw recovery can therefore precede scoreboard catch-up.

## What went well

- PostgreSQL kept the unfinished batch invisible and preserved earlier
  commits. Spark retried batch 1 with the same checkpoint ID. The replayed
  batch committed 154 accepted rows and three quarantine receipts.
- The observer kept tracking arrivals and emitted one warning and one
  clear through Mailpit. Reconciliation accounted for all 1,520 source
  rows across 19 files at the original scoreboard's recovery boundary.

## Follow-up actions

| Owner | Action |
| --- | --- |
| Pipeline maintainer | Preserve the checkpoint and compare source offsets with PostgreSQL receipts whenever a writer dies mid-batch. |
| Analytics operator | Check scoreboard coverage independently after a freshness clear. Record the outbox boundary and show the latest publication time when totals are behind. |

The timestamped evidence is in the local `work/logs/m6-drills-20261217T091555Z*`
files. The response steps are in the [runbook](runbook.md#recover-an-ingestion-job-killed-mid-batch).
