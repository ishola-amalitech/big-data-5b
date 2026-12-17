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
ingestion after query startup, including its first data batch. The
[live alert drill](#live-alert-and-recovery-drill) measured behavior during
a deliberate interruption.
The source files and generator, observer, PostgreSQL writer, and resource
logs are identified by the run ID above.

## Load-test input baselines

Measure input in source event rows per second. Count every CSV data row,
including repeats and malformed rows, because each adds to the ingestion
workload. Exclude headers. For each run, reconcile per-file counts from the
generator log with the completed source CSVs using `generator_counts` and
`read_file` from `jobs.profile_feed`.

Use the source file modification times as write-time estimates. Order files
by generator sequence. Divide the rows in file 2 through the last file by the
elapsed seconds between the first and last file writes. The first file starts
the measurement window, so its rows are excluded from the numerator. This
measures the feed's rate while files are arriving. It is separate from the
observer's landing-to-queryable measurement.

Run the supplied generator in a fresh source directory under `landing/`.
The normal run used the default three-second interval. Add `--flash-sale`
for the promotion run. The flag increases rows per file while keeping the
file interval the same.

```bash
TZ=UTC uv run --locked python provided_resources/event_generator.py \
  --cohort cohort_1 --out "$SOURCE" --minutes 3 --interval 3
```

Both runs used Python 3.14.10. The generator used its built-in pacing in
both cases, with the three-minute duration and three-second interval above.

| Run ID | Mode | Files | Total source rows | Rows in rate window | Window (s) | Measured rows/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `normal-freshness-20261216T152752Z` | Normal | 60 | 4,718 | 4,612 | 177.128 | 26.04 |
| `load-baseline-flash-20261216T155835Z` | Flash sale | 60 | 11,527 | 11,321 | 177.245 | 63.87 |

The normal baseline reuses the source files from the earlier ingestion run
on 2 CPUs and 4 GiB. Its independent observer timestamps give 26.00 rows/s
over 177.384 seconds using the same 4,612 rows. The flash run measured the
generator alone. It has no PostgreSQL latency or scoreboard observations.

This three-minute flash sample produced **2.45×** the normal rate
(`63.87 / 26.04`). The generator varies batch sizes independently in the two
modes, so the sample ratio and the brief's planning assumption of roughly
2× describe different things. Tripled normal traffic projects to
**78.11 rows/s** (`3 × 26.04`, calculated before rounding). Start the paced
load tests at requested rates of 35, 70, and 85 rows/s to step above normal,
the observed flash sample, and projected tripled traffic. Check the achieved
rate and freshness in each run before increasing load further.

Local evidence is under `landing/<run>-source/` and
`work/logs/<run>-generator.log` and `work/logs/<run>-input-rate.json` for each
run ID above. The flash run's start and finish are recorded in
`work/logs/load-baseline-flash-20261216T155835Z-timing.txt`.

## Spark load staircase

Each step used the same folder ingestion path as the normal freshness run.
The Spark 4.1.3 service had **2 CPUs and 4 GiB** and ran with `local[2]`, a
two-second trigger, and up to 32 input files per trigger. The publisher
scanned at half-second intervals. The independent observer polled
PostgreSQL 16.16 every second. The generator ran on host Python 3.14.10.
The writer and observer used container Python 3.10.12. Runs used fresh
source and ready directories, feed IDs, and checkpoints so independently
generated event IDs could overlap safely. The scoreboard job was inactive
during these ingestion tests.

Each step requested one minute of paced `cohort_1` traffic. Wait for the
Spark checkpoint metadata and `offsets/` directory and start the observer
before generating any measured files. After generation, keep the jobs
running until all files are visible or the drain window ends. Keep the
observer running for up to 60 seconds after source verification. Stop the
observer cleanly so it records any remaining pending files.

To reproduce a step, use a fresh `FEED` identifier and `RATE` in source
rows per second. Set those variables and run the publisher, writer,
observer, and generator in separate terminals in the order shown.

```bash
mkdir -p "landing/$FEED-source" "landing/$FEED-ready"
uv run --locked python -m jobs.publish_feed \
  "landing/$FEED-source" "landing/$FEED-ready" --cohort cohort_1 --watch

docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  spark-submit --master 'local[2]' /opt/kloudkart/jobs/validate_feed.py \
  --ready "/opt/kloudkart/landing/$FEED-ready" --postgres-feed "$FEED" \
  --checkpoint "/opt/kloudkart/checkpoints/$FEED-ingestion" \
  --trigger-seconds 2 --max-files-per-trigger 32

docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  python3 /opt/kloudkart/jobs/observe_freshness.py \
  --source "/opt/kloudkart/landing/$FEED-source" --feed "$FEED" \
  --interval 1 --watch

TZ=UTC uv run --locked python provided_resources/event_generator.py \
  --cohort cohort_1 --out "landing/$FEED-source" --minutes 1 --rate "$RATE"
```

The achieved rate uses the same first-to-last write window as the input
baselines. The reconciliation checks the generator footer against all CSV
row counts and then compares each file's count to the observer's arrival
and final outcome. Latency percentiles use only files with a queryable
observation. Pending files are reported separately with their observed wait.

The preliminary run `load-stage2-20261216T160559Z-r35` stopped after Spark
hit a file-permission error. The harness had made the generated inputs
readable only by the host user. The remaining runs used the lab's regular
file permissions so the container could read the source CSVs. Their logs
remained private on the host. The preliminary run is excluded from the
throughput comparison.

The first 680 rows/s attempt (`load-stage2-20261216T160731Z-r680`) landed
40,822 rows across 512 files. PostgreSQL had 39,421 accepted, 1,099
quarantined, and 302 repeat receipts. The observer missed part of the run
while a visibility query was active for at least 87.8 seconds. The latency
measurement is incomplete, so this attempt is excluded from the freshness
verdict.

The observer now checks each accepted receipt against the raw-event
primary key. The revised query returned the same totals as the previous
query on a six-file sample and completed a check across all 512 files from
the interrupted run. A two-second statement timeout bounds each check.
On timeout, the observer leaves files pending, logs the problem, and
retries on its next scan. The revised observer was used from the tripled
volume recheck onward.

### Results on 2026-12-16

`A` denotes run IDs prefixed with `load-stage2-20261216T160731Z`. `B`
denotes `load-stage2-observer-20261216T161736Z`. Append the rate suffix
shown below to locate each run. Each requested rate ran for one minute.
The p95 is the nearest-rank 95th percentile of queryable files.

| Run | Requested rows/s | Achieved rows/s | Landed files | Source rows | Median (s) | P95 (s) | Max (s) | Queryable over 30 s | Pending at stop |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A `-r35` | 35 | 34.69 | 27 | 2,139 | 2.026 | 6.047 | 8.055 | 0 | 0 |
| A `-r70` | 70 | 69.24 | 53 | 4,225 | 2.015 | 8.134 | 9.139 | 0 | 0 |
| A `-r85` | 85 | 85.32 | 64 | 5,127 | 2.158 | 8.042 | 9.061 | 0 | 0 |
| A `-r170` | 170 | 169.60 | 129 | 10,214 | 2.689 | 7.425 | 9.435 | 0 | 0 |
| A `-r340` | 340 | 339.93 | 261 | 20,418 | 3.185 | 12.716 | 15.753 | 0 | 0 |
| B `-r85` recheck | 85 | 85.32 | 64 | 5,127 | 2.012 | 7.061 | 9.067 | 0 | 0 |
| B `-r680` | 680 | 680.05 | 512 | 40,822 | 3.060 | 10.162 | 11.201 | 0 | 0 |
| B `-r1360` | 1,360 | 1,359.86 | 1,021 | 81,693 | 14.837 | 19.314 | 20.450 | 0 | 0 |
| B `-r2720` | 2,720 | 2,719.45 | 2,018 | 163,200 | 44.874 | 67.589 | 70.616 | 1,230 | 322 |

- **Flash-sale and tripled workloads passed.** The 69.24 rows/s step
  exceeded the observed flash-sale rate of 63.87 rows/s. The 85.32 rows/s
  step exceeded the projected tripled rate of 78.11 rows/s. Every file
  from those steps was queryable within 9.14 seconds.
- **The highest passing burst was 1,359.86 rows/s.** All 1,021 files
  cleared within 20.450 seconds of their own landings. At generator exit,
  309 files were still waiting for a queryable observation. The final
  file became visible 19.278 seconds after that exit. The run establishes
  a passing one-minute burst with a drain period. Sustained capacity at
  this rate remains unmeasured.
- **The first measured miss was 2,719.45 rows/s.** The first late file
  was confirmed while the generator was still running. At generator exit,
  1,296 files were waiting for a queryable observation. At observer stop,
  1,696 files and 136,924 rows were queryable. That left 322 files and
  26,276 rows pending. Every pending file had already waited over 30
  seconds. Together with the 1,230 late queryable files, that makes
  **1,552 of 2,018 files** over the target. The generator reached its
  requested rate to within 1%, so the tested ingestion path reached its
  freshness limit before the generator reached its ceiling.

The source counts reconcile to the observer's visible and pending rows
for every completed step. The write logs account for all 136,924 queryable
rows in the miss: 132,381 accepted, 3,631 quarantined, and 912 repeats.
The remaining files were still pending at the end of this isolated run.
The 30-second crossing lies between the two tested burst rates under
these settings. These one-minute tests cover raw PostgreSQL visibility.
They leave two-hour flash-sale behavior, concurrent scoreboard refresh,
and the precise crossing rate unmeasured.

Local evidence is under `landing/<run>-source/` and
`work/logs/<run>-{generator.log,observer.jsonl,ingestion.log,summary.json}`.
Each summary records exact commands, timestamps, and the end-of-feed
backlog. The parent run's `-resources.txt` records the container limits.

## Folder reader comparison

The alternative is a single Python process that scans the published ready
folder. The benchmark used two-second polls and at most 32 files per
transaction, matching the Spark trigger interval and file limit. It accepts
the supplied generator's one-line CSV records, uses the same product
catalogue, and calls the same PostgreSQL writer for identities, raw events,
receipts, and the scoreboard outbox. Each poll processes available files
in filename order. On restart it rescans the ready directory. The shared
writer skips committed file positions, though a large directory would
increase restart work. The experiment isolates ingestion and outbox writes.
It leaves scoreboard aggregation to the separate downstream job.

The comparison ran the Python reader in the same Compose service as Spark
with the same **2 CPUs and 4 GiB** limits and no Spark process running. The
publisher and independent one-second observer used the same configuration
as the staircase. The input driver linked the original completed CSVs into
empty source directories one at a time, preserving their bytes and names.
It scheduled each delivery using the original file's modification time
relative to the first file and a fresh monotonic clock. The runs used
distinct feed IDs so earlier PostgreSQL commits could not satisfy a new
freshness check. Original Spark observations came from the earlier runs
on the same hardware. The comparison was sequential.

Use the same publisher and observer commands as the staircase. Start the
reader after the publisher makes `.catalogue.json` available and start the
input schedule after the observer and reader are ready.

```bash
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  python3 /opt/kloudkart/jobs/poll_ready_feed.py \
  --ready "/opt/kloudkart/landing/$FEED-ready" --postgres-feed "$FEED" \
  --interval 2 --max-files 32
```

### Observations and row parity

The reader runs took place on 2026-12-17. Their run IDs are
`load-poller-20261217T075122Z-normal` and
`load-poller-20261217T075122Z-growth`. They used the original files from
`normal-freshness-20261216T152752Z` and
`load-stage2-observer-20261216T161736Z-r85` respectively.

| Input | Writer | Achieved rows/s | Files | Median (s) | P95 (s) | Max (s) | Over 30 s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Normal | Spark | 26.04 | 60 | 2.015 | 3.084 | 8.039 | 0 |
| Normal | Folder reader | 26.04 | 60 | 1.507 | 2.011 | 2.033 | 0 |
| Tripled-volume step | Spark | 85.32 | 64 | 2.012 | 7.061 | 9.067 | 0 |
| Tripled-volume step | Folder reader | 85.32 | 64 | 1.008 | 2.019 | 3.027 | 0 |

Normal traffic ran across a 177.128-second first-to-last write window.
The tripled-volume step ran across 58.850 seconds for the reader and
58.850 seconds for Spark, rounded to three decimals. Both readers cleared
every file, including the first file. The one-second observer cadence limits
the precision of the individual timings.

PostgreSQL `EXCEPT ALL` comparisons in both directions found zero row
differences in `raw_events`, `event_receipts`, `event_identity`, and
`scoreboard_outbox` after excluding feed IDs and write metadata. The
receipt totals were 4,563 accepted, 131 quarantined, and 24 repeats in the
normal run and 4,954 accepted, 147 quarantined, and 26 repeats in the
tripled-volume run. In an isolated retry check using a 106-row file, the
second write of the same source positions added no receipts. A renamed
copy added 103 repeat receipts and three quarantine receipts. The raw count
stayed at 103.

The separate `load-poller-20261217T075122Z-minute-poll` probe used a
60-second polling interval. One 106-row file landed about two seconds
after the reader was ready, just after its first scan. It took **58.141
seconds** to become queryable and missed the target with no other files
landing. This was a check of the interval proposed in the brief.

The two-second folder reader met the ingestion promise on both samples
with the same stored outcomes. Longer sustained traffic, reader capacity
above the tested workloads, and independent scoreboard refresh are still
unmeasured for this alternative.

The local evidence prefix is `work/logs/load-poller-20261217T075122Z`.
The `-driver.py` records the delivery schedule, per-run `-summary.json`
files contain timings and settings, `-resources.txt` records the container
limits, and `-parity.log` shows the database comparisons and retry check.

## Continuous scoreboard refresh

The incident rehearsal showed that a one-page-per-trigger limit could
leave the scoreboard behind while PostgreSQL raw events stayed fresh.
The live scoreboard now consumes all available outbox pages each minute.
Finite historical rebuilds still process one page per batch. The
outbox publisher checks admission-time eligibility before publishing each
page. The change leaves the daily grouping, watermark, and generation
checkpoint semantics intact.

Test the ordinary continuous scoreboard command from the
[runbook](runbook.md#start-a-feed) alongside raw ingestion and the outbox
publisher. Use a fresh feed ID and no `--available-now`. For this test the
normal `cohort_1` generator ran for four minutes on the default roughly
three-second file cadence. Spark shared the supplied container limits of
**2 CPUs and 4 GiB** between ingestion and the scoreboard. The ingestion
trigger was two seconds and the scoreboard trigger was one minute.

An independent query observed scoreboard publications in PostgreSQL.
For each publication, the test used the Spark file-source checkpoint to
find the highest consumed outbox sequence and compared the published
views, cart additions, and purchases for every UTC-day/category group
with eligible PostgreSQL events through that sequence. Publication gaps
use timestamps recorded by the database writer. The final comparison
waited for the ordinary live trigger to publish the last eligible events.

### Results on 2026-12-17

Run `scoreboard-live-20261217T102526Z` recorded four publications while
the generator was active and one after it finished. The publication after
the first batch followed 52.796 seconds later. The next three intervals
were **59.792, 60.302, and 59.606 seconds**. Each publication matched the
independent SQL totals at its outbox boundary.

| Published (UTC) | Pages consumed | Newly published events | Cumulative purchases |
| --- | ---: | ---: | ---: |
| 10:27:08.782 | 15 | 1,370 | 33 |
| 10:28:01.578 | 20 | 1,514 | 82 |
| 10:29:01.370 | 20 | 1,494 | 121 |
| 10:30:01.672 | 20 | 1,519 | 165 |
| 10:31:01.278 | 3 | 236 | 171 |

All **80 files and 6,349 source rows** reconciled to **6,133 accepted,
180 quarantined, and 36 repeats**. The final live publication included
every eligible event across eight UTC-day/category groups, with 5,189
views, 773 cart additions, and 171 purchases. The longest measured wait
from outbox admission to scoreboard publication was **60.704 seconds**.
Raw ingestion's longest observed landing-to-queryable time was **9.053
seconds**. The roughly one-minute scoreboard refresh target was met in
this four-minute normal-feed run. Flash-sale and sustained-growth
scoreboard cadence remain unmeasured.

Local evidence is under `work/logs/scoreboard-live-20261217T102526Z*`.
`-timeline.jsonl` records generator and publication times. `-summary.json`
records each checkpoint boundary, reconciled totals, and publication gap.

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
