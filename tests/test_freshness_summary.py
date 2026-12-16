import json
import tempfile
import unittest
from pathlib import Path

from jobs.summarize_freshness import summarize


class FreshnessSummaryTest(unittest.TestCase):
    def test_pending_files_and_unknown_start_times_are_accounted_for(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            generator = root / "generator.log"
            names = [f"events_{sequence:06d}_20261216T120000.csv" for sequence in range(1, 5)]
            generator.write_text(
                "".join(f"  {name}  (1 rows)\n" for name in names)
                + "4 file(s), 4 row(s) written.\n",
                encoding="utf-8",
            )
            observations = root / "probe.jsonl"
            entries = [{"kind": "start", "feed": "test", "at": "start", "interval_seconds": 1}]
            entries.extend({"kind": "landed", "file": name, "rows": 1} for name in names)
            entries.extend((
                {"kind": "queryable", "file": names[0], "rows": 1, "accepted": 0, "latency_seconds": 3},
                {"kind": "queryable", "file": names[1], "rows": 1, "accepted": 1, "latency_seconds": 31},
                {"kind": "queryable", "file": names[2], "rows": 1, "accepted": 0, "latency_seconds": None},
                {"kind": "pending", "file": names[3], "rows": 1, "observed_wait_seconds": 40},
                {"kind": "end", "at": "end"},
            ))
            observations.write_text("".join(json.dumps(entry) + "\n" for entry in entries), encoding="utf-8")
            summary = summarize(observations, generator)

        self.assertEqual(summary["measured_files"], 2)
        self.assertEqual(summary["queryable_without_start_time"], 1)
        self.assertEqual(summary["queryable_over_30_seconds"], 1)
        self.assertEqual(summary["pending_over_30_seconds"], 1)
        self.assertEqual(summary["median_seconds"], 17)
        self.assertEqual(summary["p95_seconds"], 31)
