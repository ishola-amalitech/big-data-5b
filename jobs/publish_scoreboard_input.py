"""Copy accepted, eligible events from the durable outbox into Spark's input."""

import argparse
import fcntl
import json
import os
import time
from pathlib import Path
from tempfile import NamedTemporaryFile

import psycopg
from psycopg.rows import dict_row


def publish_available(directory: Path, feed_id: str, after: int) -> int:
    # Advances over excluded rows as well. Their details remain queryable in
    # PostgreSQL and a restart starts after the last atomically published page.
    with psycopg.connect(connect_timeout=5, row_factory=dict_row) as connection:
        rows = connection.execute("""
            SELECT sequence_id, event_time, category, event_type, exclusion_reason
            FROM shopper.scoreboard_input
            WHERE feed_id = %s AND sequence_id > %s
            ORDER BY sequence_id LIMIT 5000
        """, (feed_id, after)).fetchall()

    if not rows:
        return after

    last = int(rows[-1]["sequence_id"])
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=directory, prefix=".events-", delete=False,
    ) as temporary:
        staged = Path(temporary.name)
        try:
            for row in rows:
                if row["exclusion_reason"] is None:
                    record = {
                        "event_time": row["event_time"].isoformat(),
                        "category": row["category"],
                        "event_type": row["event_type"],
                    }
                    temporary.write(json.dumps(record) + "\n")
            temporary.close()
            # Spark orders pending file-source pages by modification time.
            # Preserve page order even when the filesystem clock ties.
            previous = directory / f"events_{after:020d}.json"
            previous_time = previous.stat().st_mtime_ns if after else 0
            published_time = max(time.time_ns(), previous_time + 1_000_000)
            os.utime(staged, ns=(published_time, published_time))
            staged.replace(directory / f"events_{last:020d}.json")
        finally:
            staged.unlink(missing_ok=True)
    return last


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feed", required=True)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    directory: Path = args.directory
    feed_id: str = args.feed
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".publisher.lock").open("a+", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock.seek(0)
        recorded_feed = lock.read().strip()
        if recorded_feed and recorded_feed != feed_id:
            raise ValueError("The outbox directory belongs to a different feed")
        if not recorded_feed:
            lock.write(feed_id + "\n")
            lock.flush()
        after = max((int(path.stem.split("_")[1]) for path in directory.glob("events_*.json")), default=0)
        try:
            while True:
                previous = after
                after = publish_available(directory, feed_id, after)
                if previous != after:
                    print(f"Published scoreboard input through outbox sequence {after}.", flush=True)
                elif args.watch:
                    time.sleep(1)
                else:
                    return
        except KeyboardInterrupt:
            return


if __name__ == "__main__":
    main()
