"""Read Toy Store events from Kafka and land them as small CSV files for the incremental load.

Subscribes to toystore.<table> (consumer group "toystore-landing"), keeps the
messages in memory, and every --batch-size messages or --flush-seconds writes one
CSV per table to data/landing/<table>/part-<time>-<id>.csv.

Offsets are committed only after the files are safely on disk, so if the consumer
dies half-way nothing is lost: Kafka sends those messages again (at-least-once),
and the incremental load recognises the repeats and skips them. Files are written
under a temporary name and renamed at the end, so the loader never sees half a file.

  --idle-exit 20    stop after 20 seconds with no new messages (for one-off runs)
                    without it the consumer runs until you stop it (Ctrl+C)

Usage: python streaming/consumer.py [--batch-size 5000] [--flush-seconds 15] [--idle-exit 20]
"""
import argparse
import json
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from kafka_config import all_topics, client_config, unwrap  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "data" / "landing"


def flush(buffer):
    """Write the buffered messages, one file per table. Returns rows written."""
    stamp = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}-{uuid.uuid4().hex[:6]}"
    n = 0
    for table, rows in buffer.items():
        if not rows:
            continue
        d = LANDING / table
        d.mkdir(parents=True, exist_ok=True)
        tmp = d / f"part-{stamp}.csv.tmp"
        pd.DataFrame(rows).to_csv(tmp, index=False)
        tmp.rename(d / f"part-{stamp}.csv")
        n += len(rows)
    return n


def main(batch_size, flush_seconds, idle_exit, consumer=None):
    # the loader in the Airflow container runs as another user: let it move the files
    os.umask(0)
    if consumer is None:
        from confluent_kafka import Consumer
        consumer = Consumer(client_config(**{"group.id": "toystore-landing", "auto.offset.reset": "earliest",
                                             "enable.auto.commit": False}))
    consumer.subscribe(all_topics())

    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(now=True))

    buffer, pending, total, files = {}, 0, 0, 0
    last_flush = last_msg = time.time()
    print(f"listening on {', '.join(all_topics())}", flush=True)
    while not stop["now"]:
        msg = consumer.poll(1.0)
        now = time.time()
        if msg is not None and msg.error() is None:
            table, row = unwrap(msg.topic(), json.loads(msg.value()))
            if table:
                buffer.setdefault(table, []).append(row)
                pending += 1
            last_msg = now
        elif msg is not None:
            print("consumer error:", msg.error(), file=sys.stderr)

        if pending and (pending >= batch_size or now - last_flush >= flush_seconds):
            total += flush(buffer)
            files += sum(1 for v in buffer.values() if v)
            consumer.commit(asynchronous=False)
            print(f"landed {pending:,} events ({total:,} so far)", flush=True)
            buffer, pending, last_flush = {}, 0, now
        if idle_exit and now - last_msg >= idle_exit:
            break
        if msg is None and consumer.__class__.__name__ == "FakeConsumer":
            # the in-memory test consumer returns None at once instead of waiting
            if now - last_msg >= (idle_exit or 1):
                break
            time.sleep(0.01)

    if pending:
        total += flush(buffer)
        files += sum(1 for v in buffer.values() if v)
        consumer.commit(asynchronous=False)
    consumer.close()
    print(f"done: {total:,} events landed in {files} files", flush=True)
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-size", type=int, default=5000)
    ap.add_argument("--flush-seconds", type=float, default=15)
    ap.add_argument("--idle-exit", type=float, default=0, help="stop after this many idle seconds (0 = run forever)")
    a = ap.parse_args()
    sys.exit(main(a.batch_size, a.flush_seconds, a.idle_exit))
