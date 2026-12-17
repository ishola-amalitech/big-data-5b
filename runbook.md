# Kloud Kart streaming runbook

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
mkdir -p work/logs
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  python3 /opt/kloudkart/jobs/observe_freshness.py \
  --source "$SOURCE" --feed "$FEED" --interval 1 --watch --alert \
  | tee -a "work/logs/$FEED-freshness.jsonl" \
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

The full start, stop, and incident-drill procedures will be added as the
remaining operational milestones are verified.
