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

## Target verdict

The development run `freshness-probe-20261216T152426Z` verified the probe
on the supplied Spark container at 2 CPUs and 4 GiB. The generator ran
`cohort_1` for 0.2 minutes at its default interval. All four generated
files, containing 344 rows, became queryable. Observed times ranged from
**2.04 to 9.04 seconds**. A separate one-row fixture with an invalid date
became queryable through its quarantine receipt in **2.01 seconds**.

A seven-second probe with ingestion inactive returned both test files as
pending, and identified the one already present at startup. Local evidence
is under `work/logs/freshness-probe-20261216T152426Z*`.

The normal-feed run and the alert firing and clearing demonstration are
pending. The short development run verifies the measurement method.
