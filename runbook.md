# Kloud Kart streaming runbook

## Start a feed

Run these commands from the repository root with the default Compose bind
mounts. Start PostgreSQL, Spark, and the local alert inbox. For initial
database setup, apply the SQL files in the order below. Routine restarts
use the existing database, feed ID, and checkpoints.

```bash
mkdir -p landing checkpoints
docker compose --profile alerts up -d --wait db spark mailpit
for migration in jobs/sql/001_event_store.sql jobs/sql/002_scoreboard.sql; do
  docker compose exec -T db sh -c \
    'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
    < "$migration" || break
done
```

For a new local bind mount, check the
[checkpoint directory permissions](README.md#start-the-stack-and-feed)
before starting the Spark jobs.

Choose an unused `FEED` for a fresh generator run and set `COHORT` to the
assigned cohort. Use the same values and paths in each terminal.

```bash
LANDING="landing/$FEED-source"
READY_HOST="landing/$FEED-ready"
SOURCE="/opt/kloudkart/$LANDING"
READY="/opt/kloudkart/$READY_HOST"
CHECKPOINT="/opt/kloudkart/checkpoints/$FEED/ingest"
SCORE_ROOT="/opt/kloudkart/checkpoints/$FEED/scoreboard"
GENERATION=daily-v1
mkdir -p "$LANDING" "$READY_HOST"
```

Run each long-lived command below in a separate terminal, in order.
Wait for the file publisher to create `$READY_HOST/.catalogue.json` and
the outbox publisher to create `$SCORE_ROOT/input/.publisher.lock` inside
the container before starting the respective Spark jobs.

```bash
uv run --locked python -m jobs.publish_feed \
  "$LANDING" "$READY_HOST" --cohort "$COHORT" --watch

docker compose exec -T spark python3 /opt/kloudkart/jobs/publish_scoreboard_input.py \
  --feed "$FEED" --directory "$SCORE_ROOT/input" --watch

docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  spark-submit --master 'local[2]' /opt/kloudkart/jobs/validate_feed.py \
  --ready "$READY" --postgres-feed "$FEED" --checkpoint "$CHECKPOINT" \
  --trigger-seconds 2 --max-files-per-trigger 32

docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=2 \
  /opt/kloudkart/jobs/category_scoreboard.py --input "$SCORE_ROOT/input" \
  --feed "$FEED" --generation "$GENERATION" --checkpoint "$SCORE_ROOT/$GENERATION"
```

Start the [freshness observer](#freshness-alert) before starting the
generator. For a short baseline run, generate 30 seconds of traffic.
Use the local bind mount's normal file permissions so the Spark container
can read newly landed files.

```bash
set -o pipefail
(umask 077; mkdir -p work/logs)
uv run --locked python provided_resources/event_generator.py \
  --cohort "$COHORT" --out "$LANDING" --minutes 0.5 \
  | (umask 077; tee "work/logs/$FEED-generator.log")
```

## Check health

Run `docker compose --profile alerts ps` and confirm the services are up.
While files arrive, the file publisher should report completed deliveries,
the ingestion job should report committed batches, and the observer should
record `queryable` for each completed file. An idle generator can produce a
quiet log. Diagnose a stall by finding where progress stopped while work
remains pending.

Check the database independently. Run this with the same `FEED` and
`GENERATION` used to start the jobs.

```bash
docker compose exec -T db sh -c \
  'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v feed="$1" -v generation="$2"' \
  lab "$FEED" "$GENERATION" <<'SQL'
SELECT max(batch_started_at) AS latest_transaction_start,
       count(DISTINCT source_file) AS files_with_receipts, outcome, count(*) AS rows
FROM shopper.event_receipts WHERE feed_id = :'feed'
GROUP BY outcome ORDER BY outcome;

SELECT event_day, category, views, cart_additions, purchases, published_at
FROM shopper.category_scoreboard WHERE feed_id = :'feed' AND generation = :'generation'
ORDER BY event_day, category;
SQL
```

Receipt counts are cumulative for the feed. A file can appear under
multiple outcomes. Count distinct files across the whole feed for a file
total. To check scoreboard lag, compare the outbox publisher's
latest sequence and the scoreboard's batch commits, then compare the
published totals by UTC day and category with eligible rows from
`shopper.scoreboard_input`. If receipts advance and the scoreboard falls
behind, inspect the outbox publisher and scoreboard job separately.

## Stop after a baseline

1. Stop the generator with Ctrl-C or let the timed run finish. Leave the
   jobs running while the observer accounts for the final source files and
   the outbox publisher catches up.
2. Take a live scoreboard snapshot. If the live scoreboard still has a
   backlog and the input is now finite, stop its writer with Ctrl-C and
   confirm it exited. Then rerun its start command once with
   `--available-now`, using the original generation and checkpoint. This
   drains queued pages for reconciliation. Record the drain separately
   from live refresh timing.
3. Stop the remaining terminal processes with Ctrl-C. Preserve landing
   files, checkpoints, logs, and database volumes. If the entire local
   stack is idle, use `docker compose --profile alerts stop`.

## Verified pre-drill baseline

Run `m6-baseline-20261217T085304Z` used `cohort_1` for 30 seconds with both
Spark jobs running and Mailpit enabled. The independent observer accounted
for all 10 files within 14.062 seconds of observed landing. The source
profile and database receipts agreed on **851 rows = 831 accepted + 15
quarantined + 5 repeats**. The raw table had 831 distinct events, including
24 purchases. All 831 were eligible for the scoreboard under the UTC
reporting rule.

At **08:54:06 UTC on 2026-12-17**, the live scoreboard had published its
first page and showed 5 purchases while the raw store already showed 24.
The outbox publisher produced seven pages for the run. The scoreboard
configuration used for this rehearsal took one page per one-minute trigger,
which left queued pages behind raw ingestion. After stopping the live writer and draining
the finite queue with the same checkpoint and generation, the
**08:54:32 UTC** snapshot showed matching views, cart additions, and
purchases across all seven UTC-day and category groups. This establishes a
settled baseline. The subsequent [continuous scoreboard test](latency_report.md#continuous-scoreboard-refresh)
measures the live cadence after allowing all available pages per trigger.

Evidence is stored locally under `work/logs/m6-baseline-20261217T085304Z*`.
Use the generator and observer logs for file and row reconciliation,
`-live-snapshot.log` for the online view, and `-settled-snapshot.log` for
the final comparison. This rehearsal introduced no failure. Use a fresh
feed ID and checkpoints for the incident drills.

## Freshness alert

The on-call pipeline operator watches the [local Mailpit inbox](http://127.0.0.1:8025)
for messages addressed to `pipeline-on-call@kloudkart.test`. If the UI port
was customized, use `MAILPIT_UI_PORT`. Start the mail catcher with
`docker compose --profile alerts up -d --wait mailpit`.
Start the observer before the generator when possible. Set `SOURCE` to the
source directory inside the Spark container and `FEED` to the feed ID used
by the ingestion job. Run from the repository root.

```bash
set -o pipefail
(umask 077; mkdir -p work/logs)
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  python3 /opt/kloudkart/jobs/observe_freshness.py \
  --source "$SOURCE" --feed "$FEED" --interval 1 --watch --alert \
  | (umask 077; tee -a "work/logs/$FEED-freshness.jsonl") \
  | grep --line-buffered -E '"kind": "(freshness_alert|freshness_clear|database_unavailable|database_query_timeout|database_recovered|mailpit_unavailable|mailpit_delivered)"'
```

Every second during normal operation, the observer checks for completed
files and checks their committed receipts in PostgreSQL. It logs and emails one
`freshness_alert` when the oldest observed pending file exceeds 30 seconds.
The timer begins when the completed file is observed. For a file already
present when the monitor starts, the wait is measured from the first scan.
The log identifies this case with `oldest_preexisting`. A quiet feed with
no pending files produces no freshness alert.

1. Read the alert's `oldest_file`, `feed`, and `observed_wait_seconds`.
   Check whether that file reached the Spark ready directory. If it is
   absent, check the file publisher and matching `.partial` marker.
2. If the file is ready, run `docker compose ps` and inspect the ingestion
   job output for failed or stalled batches. A `database_unavailable`
   event indicates that the observer also lost its PostgreSQL connection.
   A `database_query_timeout` means the visibility check exceeded its
   two-second statement limit. Check active database queries and wait events.
   The observer keeps the files pending and retries on its next scan.
3. Restore the publisher, database connection, or ingestion job as needed.
   Restart ingestion with its existing checkpoint and feed ID.
4. Watch for the **Freshness cleared** email. The observer sends it after PostgreSQL
   confirms there are no overdue files in the pending set. It suppresses
   repeat notifications while the incident is active. Keep the same
   observer running during recovery. If Mailpit is unavailable, the observer
   logs the failure and retries queued messages on subsequent polls.
   Restarting it resets its in-memory alert state and pending email queue.

Stop the observation process with Ctrl-C. The independent query checks
visibility of accepted rows and receipts. The scoreboard publishes on
a separate cadence.

### Restart ingestion after a freshness alert

Use the same feed ID, ready directory, and ingestion checkpoint as the
stopped job. Set `READY` and `CHECKPOINT` to their container paths. Confirm
the prior ingestion process has stopped before submitting a replacement.
This example uses the two-second trigger from the freshness drill.

```bash
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  spark-submit --master 'local[2]' /opt/kloudkart/jobs/validate_feed.py \
  --ready "$READY" --postgres-feed "$FEED" --checkpoint "$CHECKPOINT" \
  --trigger-seconds 2 --max-files-per-trigger 32
```

Keep the existing observer running. Confirm both the **Freshness cleared**
email and the return of normal ingestion. Check the previously overdue
files in the observation log for a `queryable` record.

The [live drill timeline](latency_report.md#live-alert-and-recovery-drill)
records the alert, recovery, and source-to-database reconciliation for this
procedure.

## Fashion conversion alert

Apply the conversion migration after the two base migrations and before
the sale feed starts. Re-run it to add dashboard status storage to an
existing conversion-alert installation. If this times out waiting for a
lock, leave the writer running and retry during setup or a quiet interval.

```bash
docker compose exec -T db sh -c \
  'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < jobs/sql/003_conversion_alert.sql
```

Use the same `SOURCE` and `FEED` as ingestion. Run a single observer for
that feed with both alerts enabled. Start it before the promotion so it
can observe fresh arrivals on the same feed used for the baseline.

```bash
set -o pipefail
(umask 077; mkdir -p work/logs)
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  python3 /opt/kloudkart/jobs/observe_freshness.py \
  --source "$SOURCE" --feed "$FEED" --interval 1 --watch --alert --conversion-alert \
  | (umask 077; tee -a "work/logs/$FEED-freshness.jsonl")
```

- `conversion_drop` means the threshold was met while the feed was fresh.
  The on-call operator checks the Fashion discount at checkout first,
  then reviews checkout errors and payment failures. Nana decides whether
  to adjust the promotion after the checks.
- `conversion_skipped` means the monitor could not confirm freshness or
  the database check failed. Follow the [freshness response](#freshness-alert)
  before interpreting sales behaviour.
- `conversion_delivery_failed` means Mailpit did not accept the email.
  Check the local mail catcher. The observer will recalculate the signal
  before its next delivery attempt.
- `conversion_status_unavailable` means the monitor could not save the
  dashboard status. Check the alert migration and database connection.
  Mailpit delivery is checked separately.
- `conversion_clear` means the ratio recovered to within five percentage
  points of the alert's original baseline. Check the new ratio and counts
  before closing any checkout investigation.

The [signal definition and live evidence](docs/fashion_conversion_alert.md)
explain the comparison windows and sample requirements.
Select the sale feed in Streamlit to see the monitor state and the counts
behind it. The panel is live for that feed across the scoreboard's
reporting-day and category filters.

## Recover an ingestion job killed mid-batch

1. Record the alert time, feed ID, current checkpoint, and last commit
   in `$CHECKPOINT/commits/`. Confirm the old ingestion process exited.
   Leave the generator, publishers, and freshness observer running.
2. Compare the highest numbered entries in the ingestion checkpoint's
   `offsets/` and `commits/` directories. A batch with an offset and no
   commit may already have committed to PostgreSQL. Use
   `$CHECKPOINT/sources/0/` to identify its files and check the receipts
   for those filenames. A batch with no committed receipts will be
   replayed. Existing receipts protect any source positions already
   committed. Treat the checkout's source files as immutable.
3. Run the [ingestion restart command](#restart-ingestion-after-a-freshness-alert)
   with the original ready directory, feed ID, and checkpoint. Check that
   the retried batch gets a commit entry and the freshness observer
   confirms the overdue files are queryable. Wait for the Mailpit clear
   if an alert fired.
4. Reconcile completed input rows with accepted, repeated, and quarantined
   receipts by file. Compare the accepted purchase count against distinct
   raw purchase IDs. Compare scoreboard views, cart additions, and
   purchases with eligible outbox events at the same coverage boundary.
   Record scoreboard lag separately from PostgreSQL recovery. For a
   finite set of queued pages, use the [baseline drain procedure](#stop-after-a-baseline).

For a finished generator run, these commands check the source and its
observed receipt counts. Capture the generator output in the stated log
when starting it. The observer log must contain a clean end record.

```bash
uv run --locked python -m jobs.profile_feed \
  "$LANDING" "work/logs/$FEED-generator.log"
uv run --locked python -m jobs.summarize_freshness \
  "work/logs/$FEED-freshness.jsonl" "work/logs/$FEED-generator.log"
```

## Deploy a checkpoint-incompatible scoreboard change

1. Record the active generation and its checkpoint ID. Stop the old
   scoreboard writer before its final snapshot. Preserve its checkpoint,
   published rows, and shared outbox input pages. Keep raw ingestion and
   the source feed running. Keep analyst queries on the old generation
   while the candidate is being verified.
2. Start the revised query with a new generation and checkpoint directory
   and the existing `$SCORE_ROOT/input`. For the practice Electronics
   rollup, run the scoreboard start command with generation
   `electronics-v2`, checkpoint `$SCORE_ROOT/electronics-v2`, and
   `--electronics-rollup --available-now`. The candidate reads from the
   first retained outbox page. For a different aggregation change, adapt
   the candidate query and the independent expected totals together.
3. After the initial rebuild, stop only the outbox publisher with Ctrl-C
   to freeze the candidate's comparison boundary. The database outbox
   continues to record raw commits. Take the highest sequence suffix of
   the final `events_*.json` page in `$SCORE_ROOT/input`. Run the candidate
   again with its new checkpoint, same generation, and `--available-now`
   so every file through that sequence is consumed. Query
   `shopper.scoreboard_input` with `sequence_id <=` that boundary and
   `exclusion_reason IS NULL`. Compute expected totals by UTC day and the
   new category rule. Compare all groups and all three counts with the
   new generation in `shopper.category_scoreboard`.
4. Switch the analyst query's generation filter only after the comparison
   matches in both directions. In Streamlit, select the new feed and
   generation. Keep the prior generation available for rollback and
   disclose the coverage boundary of its last snapshot. Restart the
   outbox publisher. It resumes after its last published sequence.
   Start the candidate with its own checkpoint and the live trigger by
   omitting `--available-now`. Check arrivals beyond the cutover boundary
   and reconcile the new counts again after catch-up.
5. If validation fails, leave analysts on the previous generation.
   Resume its original writer from its own checkpoint if it needs to
   catch up. Fix or rebuild the candidate using a different generation
   and checkpoint if its state semantics changed again.

For the practice rollup, set `BOUNDARY` to the frozen sequence suffix
converted to a decimal integer and `GENERATION=electronics-v2`. The
following comparison must return zero missing and extra groups.

```bash
docker compose exec -T db sh -c \
  'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v feed="$1" -v generation="$2" -v boundary="$3"' \
  lab "$FEED" "$GENERATION" "$BOUNDARY" <<'SQL'
WITH expected AS (
    SELECT event_day,
           CASE WHEN category IN ('Appliances', 'Phones and Accessories')
                THEN 'Electronics' ELSE category END AS category,
           count(*) FILTER (WHERE event_type = 'view') AS views,
           count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_additions,
           count(*) FILTER (WHERE event_type = 'purchase') AS purchases
    FROM shopper.scoreboard_input
    WHERE feed_id = :'feed' AND sequence_id <= :'boundary'::bigint
      AND exclusion_reason IS NULL
    GROUP BY 1, 2
), published AS (
    SELECT event_day, category, views, cart_additions, purchases
    FROM shopper.category_scoreboard
    WHERE feed_id = :'feed' AND generation = :'generation'
)
SELECT (SELECT count(*) FROM (TABLE expected EXCEPT ALL TABLE published) AS missing) AS missing,
       (SELECT count(*) FROM (TABLE published EXCEPT ALL TABLE expected) AS extra) AS extra;
SQL
```

### Preserve checkpoints

Use the existing checkpoint for a compatible restart. Removing it can
discard tracked file offsets and the scoreboard's accumulated state.
Keep the old checkpoint at its original path for rollback during an
incompatible change. It is safe to remove an isolated, disposable
checkpoint after its writer is stopped and any required evidence has been
saved, or after a replacement is reconciled and the rollback period has
ended. Confirm that the necessary source files, outbox pages, and database
receipts are retained before retiring a checkpoint that might need a
rebuild.

## Incident rehearsal evidence

Run `m6-drills-20261217T091555Z` used one isolated `cohort_1` feed for
both rehearsals on 2026-12-17. The preliminary instrumentation attempt
used a different feed and was abandoned after PostgreSQL truncated the
diagnostic query text. The measured run identified the writer by its
unique application name and `PgSleep` wait event.

The mid-batch restart used the original ingestion checkpoint. At the
first scoreboard reconciliation boundary, sequence **370603**, the
original generation matched **seven groups and 38 purchases**. The source
check accounted for **1,520 rows in 19 files** through that boundary.
See the [postmortem](postmortem.md) for the transaction, alert, and
recovery timestamps.

The practice change grouped Appliances and Phones and Accessories under
Electronics. It changed the Spark category state key from a string to a
department/category structure. The original `daily-v1` checkpoint and
report remained available. A probe against a disposable copy of that
checkpoint failed with `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`. While
files were still landing, the new
`electronics-v2` query reconciled all **six groups and 80 purchases**
through sequence **371940**. At **09:18:36.016 UTC**, the rehearsal's
analyst query selected `electronics-v2` after the comparison passed.

The new live writer published batches from its new checkpoint after the
switch. At **09:21:52.597 UTC**, the settled comparison through sequence
**376007** matched all six groups and **199 purchases**, including 119
purchases beyond the cutover boundary. The final source check reconciled
**90 files and 7,117 rows = 6,874 accepted + 196 quarantined + 47 repeats**.
An independent row comparison matched all receipt positions and all
accepted raw event IDs, UTC days, and categories against the source. The
observer ended with zero pending files. Final settlement used a finite
drain. See the separate [continuous scoreboard test](latency_report.md#continuous-scoreboard-refresh)
for the live refresh measurement.

The timeline, process logs, and row comparison are stored locally under
`work/logs/m6-drills-20261217T091555Z*`.

The lab submission uses the locally selected interruption and Electronics
rollup as its drill scenarios. Runbook verification used a local operator
walkthrough. An independent teammate review was unavailable.
