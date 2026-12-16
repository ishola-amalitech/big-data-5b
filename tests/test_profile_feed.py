import csv
import tempfile
import unittest
from collections.abc import Iterable
from pathlib import Path

from jobs.feed_schema import BASE_HEADER, EXPERIMENT_HEADER
from jobs.profile_feed import product_catalogue, profile


def write_csv(path: Path, rows: Iterable[tuple[str, ...]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as stream:
        csv.writer(stream).writerows(rows)


def purchase(
    key: int,
    *,
    timestamp: str = "2026-12-16 10:39:00",
    price: str = "12.50",
    currency: str = "GHS",
) -> tuple[str, ...]:
    return (
        f"e-{key:013x}", timestamp, "session", "", "9001", "Phones and Accessories",
        "checkout", "1", price, currency, "android", "Accra, Greater Accra",
    )


class ProfileFeedTest(unittest.TestCase):
    def test_matches_supplied_catalogue_boundaries(self) -> None:
        catalogue = product_catalogue()
        self.assertEqual(len(catalogue), 26)
        self.assertEqual(catalogue["9008"], "Phones and Accessories")
        self.assertEqual(catalogue["9009"], "Appliances")
        self.assertEqual(catalogue["9026"], "Groceries")
        self.assertNotIn("9027", catalogue)

    def test_reconciles_headerless_and_extended_files_without_double_counting(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            base = directory / "events_000001_20261216T104000.csv"
            headerless = directory / "events_000002_20261216T104003.csv"
            extended = directory / "events_000003_20261216T104006.csv"
            log = directory / "generator.log"
            original = purchase(1)
            invalid_date = purchase(2, timestamp="2026-13-45 99:99:99")
            truncated = purchase(3)[:6]
            conflict = purchase(1, price="13.50")
            pesewas = purchase(4, price="1250", currency="GHp")

            write_csv(base, (BASE_HEADER, original, invalid_date, truncated))
            write_csv(headerless, (original, conflict, pesewas))
            write_csv(extended, (EXPERIMENT_HEADER, purchase(5) + ("B",)))
            log.write_text(
                f"  {base.name}  (3 rows)\n"
                f"  {headerless.name}  (3 rows)\n"
                f"  {extended.name}  (1 rows)\n"
                "3 file(s), 7 row(s) written.\n"
            )

            result = profile(directory, log)

        self.assertEqual(result["file_layouts"], {"base": 1, "headerless": 1, "with_ab_variant": 1})
        self.assertEqual(result["outcomes"], {"accepted": 3, "quarantined": 3, "repeat": 1})
        self.assertEqual(result["accepted_event_types"], {"purchase": 3})
        self.assertEqual(
            result["quarantine_primary_reasons"],
            {"invalid_date": 1, "wrong_field_count": 1, "conflicting_event_id": 1},
        )
        self.assertEqual(result["findings"]["quoted_city_comma"], 6)
        self.assertEqual(result["findings"]["price_in_pesewas"], 1)

    def test_detects_generator_log_and_file_row_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            delivery = directory / "events_000001_20261216T104000.csv"
            log = directory / "generator.log"
            write_csv(delivery, (BASE_HEADER, purchase(1)))
            log.write_text(f"  {delivery.name}  (2 rows)\n1 file(s), 2 row(s) written.\n")

            with self.assertRaisesRegex(ValueError, "CSV records do not match"):
                profile(directory, log)


if __name__ == "__main__":
    unittest.main()
