"""Reconcile a normal generator run with completed freshness observations."""

import argparse
import json
import math
from pathlib import Path
from statistics import median

from jobs.freshness_alert import FRESHNESS_LIMIT_SECONDS
from jobs.profile_feed import generator_counts

TERMINAL_KINDS = {"queryable", "pending", "empty"}


def summarize(observations: Path, generator_log: Path) -> dict[str, object]:
    with observations.open(encoding="utf-8") as stream:
        entries = [json.loads(line) for line in stream]
    if not entries or entries[0]["kind"] != "start" or entries[-1]["kind"] != "end":
        raise ValueError("The observer log must contain a completed run")

    expected = generator_counts(generator_log)
    landings = [entry for entry in entries if entry["kind"] == "landed"]
    # Every source file needs exactly one landing and one final outcome.
    # Empty files carry no records and are reported separately by the observer.
    if len(landings) != len(expected) or {entry["file"]: entry["rows"] for entry in landings} != expected:
        raise ValueError("Observed file arrivals do not match the generator log")
    outcomes = [entry for entry in entries if entry["kind"] in TERMINAL_KINDS]
    if len(outcomes) != len(expected) or {entry["file"] for entry in outcomes} != expected.keys():
        raise ValueError("The observer did not account for each file exactly once")
    if any(entry.get("rows", 0) != expected[entry["file"]] for entry in outcomes):
        raise ValueError("Outcome row counts do not match the generator log")

    queryable = [entry for entry in outcomes if entry["kind"] == "queryable"]
    pending = [entry for entry in outcomes if entry["kind"] == "pending"]
    latencies = sorted(
        entry["latency_seconds"] for entry in queryable if entry["latency_seconds"] is not None
    )
    return {
        "feed": entries[0]["feed"],
        "observer_started_utc": entries[0]["at"],
        "observer_finished_utc": entries[-1]["at"],
        "poll_seconds": entries[0]["interval_seconds"],
        "files": len(expected),
        "source_rows": sum(expected.values()),
        "queryable_files": len(queryable),
        "accepted_rows": sum(entry["accepted"] for entry in queryable),
        "pending_files": len(pending),
        "pending_over_30_seconds": sum(
            entry["observed_wait_seconds"] > FRESHNESS_LIMIT_SECONDS for entry in pending
        ),
        "empty_files": sum(entry["kind"] == "empty" for entry in outcomes),
        "queryable_without_start_time": len(queryable) - len(latencies),
        "measured_files": len(latencies),
        "queryable_over_30_seconds": sum(value > FRESHNESS_LIMIT_SECONDS for value in latencies),
        "min_seconds": latencies[0] if latencies else None,
        "median_seconds": median(latencies) if latencies else None,
        "p95_seconds": latencies[math.ceil(0.95 * len(latencies)) - 1] if latencies else None,
        "max_seconds": latencies[-1] if latencies else None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observations", type=Path)
    parser.add_argument("generator_log", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.observations, args.generator_log), indent=2))


if __name__ == "__main__":
    main()
