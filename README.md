# Kloud Kart Module 5B Lab

This lab builds and verifies a streaming pipeline for Kloud Kart shopper
events. The repository includes the starter environment, feed diagnosis,
file validation, PostgreSQL event store, category scoreboard, and measured
landed-to-queryable freshness.

## Repository guide

| Path | What it contains |
| --- | --- |
| [lab_brief.md](lab_brief.md) | Requirements, incident drills, and grading criteria |
| [provided_resources/event_generator.py](provided_resources/event_generator.py) | Supplied shopper-event generator and usage notes |
| [docker-compose.yml](docker-compose.yml) and [spark/Dockerfile](spark/Dockerfile) | Local services and the Spark image build |
| [.env.example](.env.example) | Local configuration template |
| [pyproject.toml](pyproject.toml) and [uv.lock](uv.lock) | Host Python requirement and locked dependencies |
| [jobs/publish_feed.py](jobs/publish_feed.py) and [jobs/validate_feed.py](jobs/validate_feed.py) | Completed-file publication and streaming validation |
| [scripts/validate-feed.sh](scripts/validate-feed.sh) | Spark validation launcher for Parquet and PostgreSQL |
| [jobs/poll_ready_feed.py](jobs/poll_ready_feed.py) | Single-process folder reader used in the ingestion benchmark |
| [jobs/sql/001_event_store.sql](jobs/sql/001_event_store.sql) and [jobs/postgres_sink.py](jobs/postgres_sink.py) | Event-store setup and retry-safe streaming writes |
| [jobs/sql/002_scoreboard.sql](jobs/sql/002_scoreboard.sql) and [jobs/category_scoreboard.py](jobs/category_scoreboard.py) | Scoreboard schema, daily aggregation, and late-event reconciliation |
| [jobs/publish_scoreboard_input.py](jobs/publish_scoreboard_input.py) | Durable handoff from accepted raw events to the scoreboard query |
| [dashboard/app.py](dashboard/app.py) | Optional read-only Streamlit dashboard for the published scoreboard |
| [data_findings.md](data_findings.md) and [jobs/profile_feed.py](jobs/profile_feed.py) | Feed diagnosis and repeatable row reconciliation |
| [docs/pipeline_verification.md](docs/pipeline_verification.md) | Runtime evidence for validation, PostgreSQL writes, and the scoreboard |
| [decisions/](decisions/) | Four architecture decisions, including [whether Spark is justified](decisions/004-is-spark-justified.md) |
| [latency_report.md](latency_report.md) | Freshness observation method and measurement evidence |
| [runbook.md](runbook.md) | Start, stop, health checks, alert response, and incident recovery |
| [postmortem.md](postmortem.md) | Mid-batch interruption timeline, impact, recovery, and follow-up |
| [nana_memo.md](nana_memo.md) | One-page fashion sale recommendation and evidence limits |
| [docs/fashion_conversion_alert.md](docs/fashion_conversion_alert.md) | Fashion conversion-drop alert, operator response, and live evidence |

## Prerequisites

- Docker with Docker Compose
- `uv` and Python 3.10 or newer
- The assigned cohort identifier for the event generator

## Initial setup

1. If you do not already have a local `.env`, create it from the template:

   ```bash
   cp -n .env.example .env
   ```

   Set the required local values in `.env`. Do not share or commit that file.

2. Set up the host Python environment:

   ```bash
   uv sync --locked
   ```

   Keep `--locked` on installs and runs to use the versions in `uv.lock`.
   The dashboard extras pin direct dependencies by supported Python version.
   Use `uv run` for host-side Python commands. The Kafka generator dependency
   is optional; install it only if doing the queue stretch:

   ```bash
   uv sync --locked --extra kafka
   ```

3. Validate the Compose configuration from the repository root:

   ```bash
   docker compose --profile kafka --profile alerts config --quiet
   ```

   The Spark image builds from `spark/Dockerfile`. Compose mounts
   `provided_resources/event_generator.py` read-only at
   `/opt/kloudkart/event_generator.py`. Host ports bind to loopback. The Spark
   container reaches PostgreSQL at `db:5432` on the Compose network.

## Start the stack and feed

For the default local bind mounts, create the directories before starting
PostgreSQL and Spark:

```bash
mkdir -p landing checkpoints
docker compose up -d --build
docker compose ps
```

Check the Spark container can read the landing directory and write to the
checkpoints directory:

```bash
docker compose exec -T spark sh -c 'test -r "$LANDING_DIR" && test -w "$CHECKPOINT_DIR"'
```

If a new local checkpoint bind mount fails this check on Linux, set the
directory owner to the container's Spark user and its group to your host
group. Run this once on the empty checkpoint directory. The set-group-ID
bit keeps new directories in that group.

```bash
docker compose exec -T --user root spark sh -c '
  chown "$(id -u spark):$1" "$CHECKPOINT_DIR" && chmod 2770 "$CHECKPOINT_DIR"
' setup "$(id -g)"
```

Read the generator header before the first run. With the default landing
directory, run a short development feed from the host:

```bash
read -r -p 'Assigned cohort: ' COHORT
uv run --locked python provided_resources/event_generator.py \
  --cohort "$COHORT" \
  --out ./landing \
  --minutes 3
```

If `LANDING_DIR` points to a different host directory, pass that directory
to `--out`. If it points to the `spark_landing` named volume, run the generator
inside the Spark container with `--out /opt/kloudkart/landing`.

## Validate landed files in Spark

With the default host bind mount, publish a completed sample and drain it
through the validation stage. Set `input_dir` to the directory for one
generator run and use a fresh ready directory for each run. Keep the ready
directory on the same filesystem so publication can link the original file.

```bash
input_dir=landing
run_id=validation-$(date -u +%Y%m%dT%H%M%SZ)
read -r -p 'Assigned cohort: ' COHORT
uv run --locked python -m jobs.publish_feed \
  "$input_dir" "landing/$run_id" --cohort "$COHORT"

bash scripts/validate-feed.sh parquet "$run_id"
```

For a continuous run, start the publisher with `--watch` in its own terminal
and pass `--watch` to the wrapper. The validation output contains one
Parquet row per source record. A null `quarantine_reason` means the row passed
validation. The output retains the source filename, line number, and raw CSV
record. Keep the output and checkpoints local.

## Write events to PostgreSQL

Apply the event-store SQL once the database is healthy. The command can be
run again against the same schema.

```bash
docker compose exec -T db sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < jobs/sql/001_event_store.sql
```

For a ready directory created by the publisher, submit the same validation
query with the PostgreSQL sink. Use the `run_id` from the publisher example
above. Keep the ready path, feed identifier, and PostgreSQL checkpoint the
same for a restart or replay. Use a separate feed identifier and checkpoint
for each fresh simulator run because the seed can reuse IDs.

```bash
bash scripts/validate-feed.sh postgres "$run_id"
```

The sink writes three tables in the `shopper` schema.

- `event_identity` holds the decoded original fields used to recognize a
  repeat or conflict within a feed.
- `raw_events` holds one normalized row per accepted event. Purchase
  totals use one row per event, with `event_day` derived from its UTC timestamp.
- `event_receipts` accounts for each source file and line as accepted, repeated,
  or quarantined. The `quarantine` view exposes the records and reasons for review.

`batch_started_at` records when the database transaction began. Freshness
verification uses an independent observation of when committed rows become
queryable. To check rollback and duplicate handling on the live database,
run the integration check. It uses and cleans up an isolated test feed.

```bash
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark python3 - \
  < tests/verify_postgres_sink.py
```

For normal runs and load-test options, see the generator's header and
`lab_brief.md`. Preserve the supplied generator and source data. Keep generated
feed files, logs, checkpoints, and local configuration out of version control.

## Publish the category scoreboard

Apply the scoreboard SQL after the event store SQL. It queues the existing
accepted events and adds each new accepted event to the outbox in the same
transaction as the raw insert.

```bash
docker compose exec -T db sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < jobs/sql/002_scoreboard.sql
```

Use the same feed ID as the raw ingestion job. In one terminal, run the
outbox publisher. It writes completed JSON pages into the private
checkpoints mount. Keep this input directory for restarts and rebuilds.

```bash
read -r -p 'PostgreSQL feed ID: ' FEED
score_root="/opt/kloudkart/checkpoints/$FEED-scoreboard"
docker compose exec -T spark python3 /opt/kloudkart/jobs/publish_scoreboard_input.py \
  --feed "$FEED" --directory "$score_root/input" --watch
```

In another terminal, start the independent daily aggregation. Use the same
feed and generation on a normal restart. Give a new aggregation generation
its own checkpoint and compare its rows before switching analyst queries.

```bash
read -r -p 'PostgreSQL feed ID: ' FEED
score_root="/opt/kloudkart/checkpoints/$FEED-scoreboard"
docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
  spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=2 \
  /opt/kloudkart/jobs/category_scoreboard.py --input "$score_root/input" \
  --feed "$FEED" --generation daily-v1 --checkpoint "$score_root/daily-v1"
```

Query `shopper.category_scoreboard` by feed and generation. Each UTC day has
one row per active category, with views, cart additions, and purchases.
The `scoreboard_generations` table binds each generation to its Spark
checkpoint ID.
The live query processes all available outbox pages on each one-minute
trigger. See the [continuous scoreboard measurement](latency_report.md#continuous-scoreboard-refresh).
Eligible arrivals can update their day until noon UTC the following day. Query
`shopper.scoreboard_reconciliation` for accepted raw events excluded from the
live totals. See the [late-data ADR](decisions/003-late-data.md).

## Open the Streamlit dashboard

With PostgreSQL running and the scoreboard schema applied, install the
optional dashboard dependencies and start the app from the repository root.
The app reads the same local PostgreSQL settings from `.env`.

```bash
uv sync --locked --extra dashboard
uv run --locked --extra dashboard --env-file .env python -m streamlit run dashboard/app.py
```

Open [the local dashboard](http://127.0.0.1:8501). Select a feed generation,
UTC reporting day, and category. The app checks for new published totals
every 15 seconds while open and shows the recorded publication time.
Purchases held for reconciliation appear separately. Start raw ingestion
and the scoreboard publisher to see new events during a promotion.
The live Fashion conversion panel shows status, recent and baseline
ratios, and the last monitor update for the selected feed. Enable it with
the [conversion alert setup](runbook.md#fashion-conversion-alert).

Run the dashboard UI checks with the optional dependencies installed:

```bash
uv run --locked --extra dashboard python -m unittest discover -s tests -p verify_dashboard.py -v
```

On success, the runner reports three tests and ends with `OK`. The checks
cover filtering, empty scoreboards, and conversion drop, pause, recovery,
and expired status.

## Local alert inbox

```bash
docker compose --profile alerts up -d --wait mailpit
```

Open [Mailpit](http://127.0.0.1:8025) for freshness and Fashion conversion
messages. See the [freshness alert](runbook.md#freshness-alert) and
[Fashion conversion alert](runbook.md#fashion-conversion-alert) setup.

## Optional Kafka/Redpanda stretch

Start the broker:

```bash
docker compose --profile kafka up -d --wait redpanda
docker compose exec redpanda rpk topic create shopper-events -p 3
```

With the optional dependency installed, run the generator from the host.
Enter the published Redpanda port if you changed the default:

```bash
read -r -p 'Assigned cohort: ' COHORT
read -r -p 'Redpanda host port [19092]: ' BROKER_PORT
uv run --locked --extra kafka python provided_resources/event_generator.py \
  --cohort "$COHORT" \
  --sink kafka \
  --bootstrap "127.0.0.1:${BROKER_PORT:-19092}" \
  --topic shopper-events
```

The queue stretch requirements and replay procedure are in `lab_brief.md`.

## Stop and troubleshoot

Stop the containers while preserving database volumes and checkpoints. Stop a
host-side generator separately with Ctrl-C.

```bash
docker compose --profile kafka --profile alerts stop
```

If Spark fails to start with `port is already allocated` for port `4040`, its
web UI port is already in use on the host. Check which process or container is
using it, or set `SPARK_UI_PORT` in `.env` to a free host port.

Preserve the Spark checkpoint for a routine restart. Consult `lab_brief.md`
for the rules on checkpoint-incompatible changes.

## Lab evidence

Use the Compose-pinned Spark limits of 2 CPUs and 4 GB for comparable
measurements. Record actual throughput and landed-to-queryable freshness
alongside the run ID, observation date, command, and tested environment. Keep
private input files, row-level identifiers, and sensitive input fingerprints
out of documents and version control.
