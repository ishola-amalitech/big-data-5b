# Kloud Kart Module 5B Lab

This lab builds and verifies a streaming pipeline for Kloud Kart shopper
events. The repository includes the starter environment, feed, and source
data diagnosis. The streaming job, table SQL, and freshness measurements are
pending.

## Repository guide

| Path | What it contains |
| --- | --- |
| [lab_brief.md](lab_brief.md) | Requirements, incident drills, and grading criteria |
| [provided_resources/event_generator.py](provided_resources/event_generator.py) | Supplied shopper-event generator and usage notes |
| [docker-compose.yml](docker-compose.yml) and [spark/Dockerfile](spark/Dockerfile) | Local services and the Spark image build |
| [.env.example](.env.example) | Local configuration template |
| [pyproject.toml](pyproject.toml) and [uv.lock](uv.lock) | Host Python requirement and locked dependencies |
| `jobs/` and PostgreSQL table SQL | Planned pipeline and database setup |
| [data_findings.md](data_findings.md) and [jobs/profile_feed.py](jobs/profile_feed.py) | Feed diagnosis and repeatable row reconciliation |
| `latency_report.md` and `decisions/` | Planned freshness measurements and architecture decisions |
| `runbook.md`, `postmortem.md`, and Nana’s memo | Planned recovery instructions, incident evidence, and business recommendation |
| Improvement beyond the brief | Planned implementation and demonstration |

## Prerequisites

- Docker with Docker Compose
- `uv` and a host Python interpreter compatible with `pyproject.toml` (Python 3.9 or newer)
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

Start PostgreSQL and Spark:

```bash
docker compose up -d --build
docker compose ps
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

After the streaming job and its PostgreSQL tables are ready, submit the job
inside the Spark container. Enter the Python filename from `jobs/`:

```bash
read -r -p 'Job filename: ' JOB_FILE
docker compose exec spark spark-submit "/opt/kloudkart/jobs/$JOB_FILE"
```

For normal runs and load-test options, see the generator's header and
`lab_brief.md`. Preserve the supplied generator and source data. Keep generated
feed files, logs, checkpoints, and local configuration out of version control.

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
Start Mailpit with `docker compose --profile alerts up -d mailpit`.

## Stop and troubleshoot

Stop the containers while preserving database volumes and checkpoints. Stop a
host-side generator separately with Ctrl-C.

```bash
docker compose --profile kafka --profile alerts stop
```

If Spark fails to start with `port is already allocated` for port `4040`, its
web UI port is already in use on the host. Check which process or container is
using it, or set `SPARK_UI_PORT` in `.env` to a free host port.

Do not delete or replace a Spark checkpoint for a routine restart. Follow the
recovery guidance in `runbook.md` once it has been written, and consult
`lab_brief.md` for the rules on checkpoint-incompatible changes.

## Lab evidence

Use the Compose-pinned Spark limits of 2 CPUs and 4 GB for comparable
measurements. Record actual throughput and landed-to-queryable freshness
alongside the run ID, observation date, command, and tested environment. Keep
private input files, row-level identifiers, and sensitive input fingerprints
out of documents and version control.
