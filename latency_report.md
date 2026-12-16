# Landed-to-queryable freshness

## Measurement method

Start the observer on an empty source directory before the generator starts.
It polls for final CSV names and waits for the matching `.partial` marker
to disappear. The timestamp of the first scan that sees a completed file
is the observed landing time. Use the same feed ID for the observer and
the ingestion job.

The observer uses a separate PostgreSQL connection. It counts the file's
committed receipts and checks that each accepted receipt has its raw event
visible in the same query. A file containing only repeats or quarantined rows
becomes queryable when all its receipts are visible. Empty files are logged
separately because they have zero rows to query. The observer logs files
still pending at the end with their elapsed wait. Files already present at
startup have an unknown landing time and are excluded from latency figures.

The observer records UTC timestamps for evidence and uses a monotonic clock
for elapsed time. A one-second poll interval means each endpoint is sampled
rather than observed at the exact instant it changed. Query time and scan
time can widen that gap. The elapsed values measure the interval between
the two observations. Near the 30-second target, measurement uncertainty
must be considered. The scoreboard's roughly one-minute publication cadence
is measured separately.

Use the supplied Compose stack and keep Spark at **2 CPUs and 4 GiB**. Run
the probe in a separate process while ingestion is running. For example, with
`FEED` set to the ingestion feed ID and `SOURCE` set to that run's source
directory as seen inside the container:

```bash
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  python3 /opt/kloudkart/jobs/observe_freshness.py \
  --source "$SOURCE" --feed "$FEED" --interval 1 --seconds 60
```

Capture the JSON lines under `work/logs/`. The output contains run metadata,
file names, observations, and counts. Keep the input CSVs and the observations
local.

## Development probe

The development run `freshness-probe-20261216T152426Z` verified the probe
on the supplied Spark container at 2 CPUs and 4 GiB. The generator ran
`cohort_1` for 0.2 minutes at its default interval. All four generated
files, containing 344 rows, became queryable. Observed times ranged from
**2.04 to 9.04 seconds**. A separate one-row fixture with an invalid date
became queryable through its quarantine receipt in **2.01 seconds**.

A seven-second probe with ingestion inactive returned both test files as
pending, and identified the one already present at startup. Local evidence
is under `work/logs/freshness-probe-20261216T152426Z*`.

## Normal-feed run

Run `normal-freshness-20261216T152752Z` used the normal `cohort_1`
generator for three minutes at its default three-second file interval.
Spark had **2 CPUs and 4 GiB**. Ingestion used two local workers, a
two-second continuous trigger, and up to 32 files per trigger. The
publisher was in watch mode. The observer ran for 220 seconds at a
one-second poll interval, starting before the feed and continuing after
it finished. This was an ingestion-only baseline. The scoreboard has its
own previously measured cadence.

To reproduce the ingestion configuration with a separate run ID, publish
completed files as described in the [README](README.md#validate-landed-files-in-spark),
then start the sink with `--trigger-seconds 2 --max-files-per-trigger 32`
and its own checkpoint. Start the observer before running the generator
with `--cohort cohort_1 --minutes 3`. Point both the observer and the sink
at the same feed ID.

Reconcile the observations to the normal generator log:

```bash
run=normal-freshness-20261216T152752Z
uv run --locked python -m jobs.summarize_freshness \
  "work/logs/$run-observer.jsonl" "work/logs/$run-generator.log"
```

| Observation | Result |
| --- | ---: |
| Files queryable within 30 seconds | 60 of 60 |
| Source rows with queryable receipts | 4,718 |
| Accepted events queryable | 4,563 |
| Files pending at observer shutdown | 0 |
| Shortest observed time | 1.005 s |
| Median observed time | 2.015 s |
| 95th percentile observed time | 3.084 s |
| Longest observed time | 8.039 s |

The 95th percentile is the 57th result in the ordered list of 60
observations. Values above show the precision of the recorded elapsed
times. The one-second polling interval governs measurement precision.

**The 30-second target was met in this normal-feed baseline.** The
recorded margin is larger than the poll interval. This run measured
ingestion after query startup, including its first data batch. The alert
and recovery tests will measure behavior during a deliberate interruption.
The source files and generator, observer, PostgreSQL writer, and resource
logs are identified by the run ID above.

## Freshness alert

The independent observer can run continuously with `--watch --alert`.
It sends the warning and recovery email to the on-call operator's local
Mailpit inbox and records both transitions in the audit log. The threshold
matches the lab's 30-second target.
The one-second polling cadence gives the operator an observation soon
after a breach without requiring continuous database queries. The monitor
emits one warning while an overdue backlog persists and clears after a
successful database check shows no overdue pending file.

See the [runbook](runbook.md#freshness-alert) for the command and first
response. The initial Mailpit delivery check captured one warning and one
clearing email under `mailpit-delivery-test-20261216T154514Z`.

## Live alert and recovery drill

Run `mailpit-drill-20261216T154832Z` used the normal `cohort_1` generator
for 1.5 minutes. The publisher and one-second observer kept running while
ingestion paused. Spark ran at **2 CPUs and 4 GiB** with two local workers
and a two-second ingestion trigger. Ingestion restarted from the same
checkpoint while the generator was still producing files.

| UTC time on 2026-12-16 | Observation |
| --- | --- |
| 15:48:59.763 | Ingestion paused. |
| 15:49:00.533 | The observer saw the oldest pending file land. |
| 15:49:30.652 | Mailpit received the warning. The observer recorded a wait of 30.107 seconds and 11 pending files. |
| 15:49:36.481 | Ingestion restarted with the same checkpoint and feed ID. |
| 15:49:39.859 | The oldest file became queryable. The observer found no remaining overdue files. |
| 15:49:39.863 | Mailpit received the all-clear. |
| 15:50:18.316 | The observer saw the final new file land after the all-clear. |

Mailpit contained exactly one warning and one all-clear for the drill. The
observer cleared the incident **9.219 seconds after firing** and **3.378
seconds after ingestion restarted**. Four files exceeded 30 seconds during
the intentional pause. The slowest file took **39.325 seconds** to become
queryable.

The final database counts matched the independent source profile. All
**30 files and 2,427 rows** were accounted for as **2,338 accepted events**,
**69 quarantined rows**, and **20 repeats**. No files were pending at the end.
The generator log, observer timestamps, Mailpit inbox snapshot, and
reconciliation are under `work/logs/mailpit-drill-20261216T154832Z*`.
