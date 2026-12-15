# Kloud Kart Module 5B Lab

This project builds and verifies a streaming pipeline for Kloud Kart shopper
events. The requirements and grading criteria are in [lab_brief.md](./lab_brief.md).

## Prerequisites

- Docker with Docker Compose
- `uv`
- The assigned cohort identifier for the event generator

## Initial setup

1. If you do not already have a local `.env`, create it from the template:

   ```bash
   cp -n .env.example .env
   ```

   Set the required local values in `.env`. Do not share or commit that file.

2. Set up the host Python environment:

   ```bash
   uv sync
   ```

   Use `uv run` for host-side Python commands. The Kafka generator dependency
   is optional; install it only if doing the queue stretch:

   ```bash
   uv sync --extra kafka
   ```

3. Check that the build and bind-mount paths in `docker-compose.yml` exist
   before starting the containers. The Spark image is built from
   `spark/Dockerfile`. The supplied generator source is
   `provided_resources/event_generator.py`; Compose also mounts
   `./event_generator.py` into the Spark container, so verify that path is a
   file if you plan to run the generator inside that container.

## Start the stack and feed

Start PostgreSQL and Spark:

```bash
docker compose up -d --build
docker compose ps
```

The generator is normally run on the host. For a short development feed:

```bash
uv run python provided_resources/event_generator.py \
  --cohort <assigned-cohort> \
  --out ./landing \
  --minutes 3
```

The streaming job belongs in `jobs/` and checkpoints belong in `checkpoints/`.
After creating the job, submit it inside the Spark container:

```bash
docker compose exec spark spark-submit \
  /opt/kloudkart/jobs/<your_job>.py
```

For normal runs and load-test options, see the generator's header and
`lab_brief.md`. Preserve the supplied generator and source data. Keep generated
feed files, logs, checkpoints, and local configuration out of version control.

## Optional Kafka/Redpanda stretch

Start the optional services:

```bash
docker compose --profile kafka --profile alerts up -d
docker compose exec redpanda rpk topic create shopper-events -p 3
```

With the optional dependency installed, the generator can publish to the topic:

```bash
uv run python provided_resources/event_generator.py \
  --cohort <assigned-cohort> \
  --sink kafka \
  --bootstrap localhost:19092 \
  --topic shopper-events
```

The queue stretch is optional. Its requirements and replay procedure are in
`lab_brief.md`.

## Stop and troubleshoot

Stop the containers without removing database volumes or checkpoints:

```bash
docker compose stop
```

If Spark fails to start with `port is already allocated` for port `4040`, its
web UI port is already in use on the host. Check which process or container is
using it, or set `SPARK_UI_PORT` in `.env` to a free host port.

Do not delete or replace a Spark checkpoint for a routine restart. Follow the
recovery guidance in `runbook.md` once it has been written, and consult
`lab_brief.md` for the rules on checkpoint-incompatible changes.

## Lab evidence

Use the Compose-pinned Spark limits of 2 CPUs and 4 GB for comparable
measurements. Record actual throughput and landed-to-queryable freshness; do
not report targets or estimates as measured results. The required reports,
decision records, alert demonstration, recovery drills, and final memo are
listed in `lab_brief.md`.
