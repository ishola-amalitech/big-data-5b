"""Publish completed generator deliveries into a Spark-readable directory."""

import argparse
import json
import os
import time
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Protocol, cast

from jobs.feed_schema import CatalogueProduct, FeedCatalogue
from provided_resources.event_generator import Feed


class CatalogueSource(Protocol):
    products: list[CatalogueProduct]


def publish_ready(source: Path, ready: Path) -> int:
    """Link complete files without replacing an existing delivery."""
    published = 0
    for delivery in source.glob("events_*.csv"):
        # The generator creates this marker before exposing the final filename.
        # The copy branch removes it only after the final file is complete.
        if delivery.with_name(f".{delivery.name}.partial").exists():
            continue
        destination = ready / delivery.name
        try:
            os.link(delivery, destination)
        except FileExistsError:
            # A restart can safely visit the same immutable deliveries again.
            if not destination.samefile(delivery):
                raise ValueError(f"A different delivery already uses {destination.name}")
            continue
        published += 1
    return published


def write_catalogue(source: Path, ready: Path, cohort: str) -> None:
    # The feed's catalogue is fixed at startup for a given cohort.
    # Build the reference without running the generator or changing its files.
    feed = cast(CatalogueSource, Feed(cohort, source, False))
    record: FeedCatalogue = {"cohort": cohort, "products": feed.products}
    destination = ready / ".catalogue.json"
    if not destination.exists():
        with NamedTemporaryFile(mode="w", dir=ready, prefix=".catalogue-", encoding="utf-8") as temporary:
            json.dump(record, temporary)
            temporary.flush()
            # The Spark process runs as a separate user in the container.
            os.chmod(temporary.name, 0o644)
            try:
                os.link(temporary.name, destination)
            except FileExistsError:
                pass
    if json.loads(destination.read_text(encoding="utf-8")) != record:
        raise ValueError(f"Catalogue disagrees with cohort {cohort} in {ready}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("ready", type=Path)
    parser.add_argument("--cohort", required=True)
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    source: Path = args.source.resolve()
    ready: Path = args.ready.resolve()
    if not source.is_dir() or ready == source:
        parser.error("Use an existing source and a separate ready directory")
    ready.mkdir(parents=True, exist_ok=True)
    write_catalogue(source, ready, args.cohort)
    try:
        while True:
            published = publish_ready(source, ready)
            if published or not args.watch:
                print(f"Published {published} completed file(s).", flush=True)
            if not args.watch:
                return
            time.sleep(0.5)
    except KeyboardInterrupt:
        return


if __name__ == "__main__":
    main()
