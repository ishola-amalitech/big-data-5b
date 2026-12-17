"""Exercise the dashboard using isolated UI fixtures."""

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import unittest
from unittest.mock import patch

from streamlit.testing.v1 import AppTest
from streamlit.testing.v1.element_tree import Selectbox

from dashboard import scoreboard

APP = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
TODAY = date(2026, 12, 16)
YESTERDAY = date(2026, 12, 15)
PUBLISHED = datetime(2026, 12, 16, 14, 30, tzinfo=timezone.utc)


class DashboardTest(unittest.TestCase):
    def test_category_filter_and_day_with_only_reconciliation(self) -> None:
        with (
            patch.object(scoreboard, "connect"),
            patch.object(scoreboard, "publications", return_value=[("fixture", "daily-v1")]),
            patch.object(scoreboard, "reporting_days", return_value=[TODAY, YESTERDAY]),
            patch.object(scoreboard, "category_totals", side_effect=self.category_totals),
            patch.object(scoreboard, "reconciliation_totals", side_effect=self.reconciliation_totals),
            patch.object(scoreboard, "fashion_conversion", return_value=None),
        ):
            app = AppTest.from_file(str(APP), default_timeout=20).run()
            self.assertFalse(app.exception)
            self.assertEqual(self.metric_values(app), ["16", "5", "3", "0"])

            self.selectbox(app, "Category").set_value("Fashion").run()
            self.assertFalse(app.exception)
            self.assertEqual(self.metric_values(app), ["10", "3", "2", "0"])

            self.selectbox(app, "Reporting day (UTC)").set_value(YESTERDAY).run()
            self.assertFalse(app.exception)
            self.assertEqual(self.metric_values(app), ["—", "—", "—", "1"])

    def test_empty_scoreboard(self) -> None:
        with (
            patch.object(scoreboard, "connect"),
            patch.object(scoreboard, "publications", return_value=[]),
        ):
            app = AppTest.from_file(str(APP), default_timeout=20).run()
        self.assertFalse(app.exception)
        self.assertIn("waiting for its first publication", app.info[0].value)

    def test_fashion_conversion_shows_drop_recovery_and_expired_checks(self) -> None:
        now = PUBLISHED
        with (
            patch.object(scoreboard, "connect"),
            patch.object(scoreboard, "utc_now", return_value=now),
            patch.object(scoreboard, "publications", return_value=[("fixture", "daily-v1")]),
            patch.object(scoreboard, "reporting_days", return_value=[TODAY]),
            patch.object(scoreboard, "category_totals", side_effect=self.category_totals),
            patch.object(scoreboard, "reconciliation_totals", return_value=[]),
            patch.object(scoreboard, "fashion_conversion") as conversion,
        ):
            conversion.return_value = scoreboard.FashionConversion(now, "drop", 80, 12, 60, 30)
            app = AppTest.from_file(str(APP), default_timeout=20).run()
            self.assertFalse(app.exception)
            self.assertIn("Fashion conversion dropped", app.error[0].value)
            self.assertEqual(self.metric_values(app)[3:5], ["15.0%", "50.0%"])

            conversion.return_value = scoreboard.FashionConversion(now, "recovered", 80, 40, 60, 30)
            app.run()
            self.assertFalse(app.exception)
            self.assertIn("Fashion conversion recovered", app.success[0].value)

            conversion.return_value = scoreboard.FashionConversion(now, "paused", None, None, None, None)
            app.run()
            self.assertIn("freshness is unconfirmed", app.warning[0].value)
            self.assertFalse(app.error)

            conversion.return_value = scoreboard.FashionConversion(now - timedelta(minutes=3), "drop", 80, 12, 60, 30)
            app.run()
            self.assertIn("has not updated recently", app.warning[0].value)
            self.assertFalse(app.error)

    @staticmethod
    def category_totals(
        _connection: object, _publication: scoreboard.Publication, day: date,
    ) -> list[scoreboard.CategoryTotal]:
        if day == YESTERDAY:
            return []
        return [
            scoreboard.CategoryTotal("Fashion", 10, 3, 2, PUBLISHED),
            scoreboard.CategoryTotal("Groceries", 6, 2, 1, PUBLISHED),
        ]

    @staticmethod
    def reconciliation_totals(
        _connection: object, _feed: str, day: date,
    ) -> list[scoreboard.ReconciliationTotal]:
        if day == TODAY:
            return []
        return [scoreboard.ReconciliationTotal("Fashion", "closed_reporting_day", 1, 1)]

    @staticmethod
    def metric_values(app: AppTest) -> list[str]:
        return [metric.value for metric in app.metric]

    @staticmethod
    def selectbox(app: AppTest, label: str) -> Selectbox[object]:
        return next(widget for widget in app.selectbox if widget.label == label)
