import unittest
from datetime import datetime, timedelta, timezone
from fractions import Fraction

from jobs.conversion_alert import ConversionSample, feed_is_fresh


class ConversionAlertTest(unittest.TestCase):
    def sample(self, current: tuple[int, int], baseline: tuple[int, int] = (60, 30)) -> ConversionSample:
        end = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)
        return ConversionSample(end - timedelta(minutes=20), end - timedelta(minutes=5), end, *current, *baseline)

    def test_drop_requires_a_relative_and_percentage_point_decline(self) -> None:
        self.assertEqual(self.sample((20, 7)).transition(None), "conversion_drop")
        self.assertIsNone(self.sample((20, 8)).transition(None))  # 50% to 40%
        self.assertIsNone(self.sample((100, 10), (100, 15)).transition(None))  # 15% to 10%

    def test_low_samples_do_not_open_or_clear_an_incident(self) -> None:
        for sample in (self.sample((19, 0)), self.sample((20, 0), (59, 30)), self.sample((20, 0), (60, 9))):
            self.assertIsNone(sample.transition(None))
            self.assertIsNone(sample.transition(Fraction(1, 2)))
        self.assertIsNone(self.sample((0, 0), (0, 0)).evidence()["current_pct"])

    def test_active_drop_is_suppressed_until_ratio_recovers(self) -> None:
        reference = Fraction(1, 2)
        self.assertIsNone(self.sample((80, 12)).transition(reference))
        self.assertIsNone(self.sample((100, 44)).transition(reference))
        self.assertIsNone(self.sample((80, 12), (80, 12)).transition(reference))
        self.assertEqual(self.sample((100, 45)).transition(reference), "conversion_clear")
        self.assertIsNone(self.sample((100, 50)).transition(None))

    def test_requires_recent_visibility_and_no_overdue_file(self) -> None:
        self.assertTrue(feed_is_fresh(30, 30, True))
        self.assertTrue(feed_is_fresh(0, None, True))
        self.assertFalse(feed_is_fresh(None, None, True))
        self.assertFalse(feed_is_fresh(30.1, None, True))
        self.assertFalse(feed_is_fresh(1, 30.1, True))
        self.assertFalse(feed_is_fresh(1, None, False))
