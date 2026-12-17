#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo 'Usage: bash scripts/validate-feed.sh {parquet|postgres} RUN_ID [--watch]' >&2
    exit 2
}

if [[ $# -lt 2 || $# -gt 3 || ! $2 =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ ]]; then
    usage
fi

run_id=$2
checkpoint_root="/opt/kloudkart/checkpoints/$run_id"
case "$1" in
    parquet) sink=(--output "$checkpoint_root/output" --checkpoint "$checkpoint_root/progress") ;;
    postgres) sink=(--postgres-feed "$run_id" --checkpoint "$checkpoint_root/postgres-progress") ;;
    *) usage ;;
esac

case "${3:---available-now}" in
    --available-now) trigger=(--available-now) ;;
    --watch) trigger=() ;;
    *) usage ;;
esac
exec docker compose exec -T -e PYTHONPATH=/opt/kloudkart spark \
    spark-submit --master 'local[2]' /opt/kloudkart/jobs/validate_feed.py \
    --ready "/opt/kloudkart/landing/$run_id" "${sink[@]}" "${trigger[@]}"
