import unittest
from unittest.mock import MagicMock, patch

from jobs.freshness_alert import FreshnessAlert, MailpitDelivery


class FreshnessAlertTest(unittest.TestCase):
    def test_quiet_feed_and_exact_threshold_do_not_alert(self) -> None:
        alert = FreshnessAlert()
        self.assertIsNone(alert.update(None, visibility_checked=True))
        self.assertIsNone(alert.update(30, visibility_checked=True))

    def test_one_alert_and_clear_per_incident(self) -> None:
        alert = FreshnessAlert()
        self.assertEqual(alert.update(30.1, visibility_checked=True), "freshness_alert")
        self.assertIsNone(alert.update(90, visibility_checked=True))
        self.assertEqual(alert.update(2, visibility_checked=True), "freshness_clear")
        self.assertIsNone(alert.update(None, visibility_checked=True))
        self.assertEqual(alert.update(31, visibility_checked=True), "freshness_alert")

    def test_database_failure_cannot_clear_an_incident(self) -> None:
        alert = FreshnessAlert()
        self.assertEqual(alert.update(31, visibility_checked=False), "freshness_alert")
        self.assertIsNone(alert.update(None, visibility_checked=False))
        self.assertEqual(alert.update(None, visibility_checked=True), "freshness_clear")

    @patch("jobs.freshness_alert.SMTP")
    def test_mailpit_delivery_retries_in_order_after_an_outage(self, smtp: MagicMock) -> None:
        delivery = MailpitDelivery()
        delivery.enqueue("freshness_alert", "sample", "now", 1, "oldest.csv", 31)
        delivery.enqueue("freshness_clear", "sample", "later", 0, None, None)
        smtp.side_effect = OSError("unavailable")
        self.assertEqual(delivery.flush(), ([], False))
        self.assertEqual(len(delivery.pending), 2)

        smtp.side_effect = None
        self.assertEqual(
            delivery.flush(), (["Freshness alert | sample", "Freshness cleared | sample"], True),
        )
        self.assertEqual(delivery.flush(), ([], True))
