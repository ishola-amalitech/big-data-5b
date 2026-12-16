import tempfile
import unittest
from pathlib import Path

from jobs.publish_feed import publish_ready


class PublishFeedTest(unittest.TestCase):
    def test_waits_for_copy_and_publishes_completed_file_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            ready = source / "ready"
            ready.mkdir()
            delivery = source / "events_000001_20261216T104000.csv"
            marker = source / f".{delivery.name}.partial"
            marker.write_text("header\nfirst event\nsecond event\n", encoding="utf-8")
            delivery.write_text("header\nfirst event\n", encoding="utf-8")

            self.assertEqual(publish_ready(source, ready), 0)
            self.assertFalse((ready / delivery.name).exists())

            delivery.write_bytes(marker.read_bytes())
            marker.unlink()

            self.assertEqual(publish_ready(source, ready), 1)
            self.assertEqual(publish_ready(source, ready), 0)
            self.assertEqual((ready / delivery.name).read_bytes(), delivery.read_bytes())

    def test_rejects_a_distinct_delivery_with_the_same_filename(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            ready = source / "ready"
            ready.mkdir()
            delivery = source / "events_000001_20261216T104000.csv"
            delivery.write_text("incoming\n", encoding="utf-8")
            (ready / delivery.name).write_text("other data\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "different delivery"):
                publish_ready(source, ready)
