"""Replay the "new" Toy Store data as live events on Kafka.

Reads data/stream_source/*.csv (made by scripts/split_initial_incremental.py), puts
every row of every table on one timeline ordered by created_at, and sends each row
as a JSON message to toystore.<table>, keyed by the row's primary key.

It remembers how far it got in data/stream_state.json, so stopping and starting
again carries on from the next event instead of sending everything twice.

  --speed 86400     replay one day of store time per real second (0 = as fast as possible)
  --limit 5000      stop after this many events (handy for a demo)
  --until DATE      stop at this point in store time
  --reset           forget the saved position and start from the first event
  --bad-events 6    also send a few broken events (negative price, unknown parent,
                    unreadable date) so you can watch the incremental load reject them

Usage: python streaming/producer.py [--speed 86400] [--limit N] [--until 2015-02-01]
"""
import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from kafka_config import KEYS, TABLES, client_config, envelope, single_topic, topic_for  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "data" / "stream_source"
STATE = ROOT / "data" / "stream_state.json"


def load_timeline():
    frames = []
    for rank, t in enumerate(TABLES):
        df = pd.read_csv(SOURCE / f"{t}.csv", dtype=str, keep_default_na=False)
        df.insert(0, "_table", t)
        df.insert(1, "_rank", rank)
        frames.append(df)
    tl = pd.concat(frames, ignore_index=True)
    tl["_ts"] = pd.to_datetime(tl["created_at"], errors="coerce")
    tl = tl.sort_values(["_ts", "_rank"], kind="stable").reset_index(drop=True)
    tl["_seq"] = range(len(tl))
    return tl


def bad_events(n):
    """A few events that the incremental load has to reject."""
    samples = [
        ("order_items", {"order_item_id": "9900001", "created_at": "2015-03-19 09:00:00", "order_id": "32313",
                         "product_id": "1", "is_primary_item": "1", "price_usd": "-49.99", "cogs_usd": "19.49"}),
        ("order_item_refunds", {"order_item_refund_id": "9900002", "created_at": "2015-03-20 10:00:00",
                                "order_item_id": "8888888", "order_id": "8888888", "refund_amount_usd": "10.00"}),
        ("orders", {"order_id": "9900003", "created_at": "not a date", "website_session_id": "472871", "user_id": "1",
                    "primary_product_id": "1", "items_purchased": "1", "price_usd": "49.99", "cogs_usd": "19.49"}),
    ]
    return [samples[i % len(samples)] for i in range(n)]


def _produce_with_retry(producer, topic, key, value, on_delivery, max_retries=20):
    for attempt in range(max_retries):
        try:
            producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
            return
        except BufferError:
            if attempt == max_retries - 1:
                raise
            producer.poll(0.5)


def main(speed, limit, until, reset, bad, producer=None):
    tl = load_timeline()
    start = 0
    if STATE.exists() and not reset:
        start = json.loads(STATE.read_text()).get("next_seq", 0)
    todo = tl.iloc[start:]
    if until:
        todo = todo[todo["_ts"] < pd.Timestamp(until)]
    if limit:
        todo = todo.head(limit)
    if todo.empty and not bad:
        print(f"Nothing left to send (position {start:,} of {len(tl):,}). Use --reset to replay from the start.")
        return 0

    from_kafka = producer is None
    if from_kafka:
        from confluent_kafka import Producer
        # Event Hubs (behind an Eventstream) doesn't take idempotent producers; the local Kafka does
        producer = Producer(client_config(**{"linger.ms": 50, "enable.idempotence": not single_topic()}))

    sent, failed = {"n": 0}, {"n": 0}

    def on_delivery(err, msg):
        if err:
            failed["n"] += 1
            print("delivery failed:", err, file=sys.stderr)
        else:
            sent["n"] += 1

    cols = {t: [c for c in pd.read_csv(SOURCE / f"{t}.csv", nrows=0).columns] for t in TABLES}
    t0, first_ts = time.time(), (todo["_ts"].iloc[0] if len(todo) else None)
    for i, r in enumerate(todo.to_dict("records")):
        table = r["_table"]
        value = {c: r[c] for c in cols[table]}
        if single_topic():
            value = envelope(table, value)
        if speed and first_ts is not None and pd.notna(r["_ts"]):
            due = (r["_ts"] - first_ts).total_seconds() / speed
            wait = due - (time.time() - t0)
            if wait > 0:
                time.sleep(wait)
        key = value["record_key"] if single_topic() else str(value[KEYS[table]])
        _produce_with_retry(producer, topic_for(table), key, json.dumps(value), on_delivery)
        if i % 1000 == 0:
            producer.poll(0)
        if i and i % 20000 == 0:
            print(f"  {i:,} events sent, store time {r['created_at']}")

    for table, value in bad_events(bad):
        key = str(value[KEYS[table]])
        if single_topic():
            value = envelope(table, value)
        _produce_with_retry(producer, topic_for(table), key, json.dumps(value), on_delivery)

    remaining = producer.flush(30) or 0
    if from_kafka is False:  # the in-memory test producer has no delivery reports
        sent["n"] = len(todo) + bad
    if len(todo) and failed["n"] == 0 and remaining == 0:
        last = todo.iloc[-1]
        STATE.write_text(json.dumps({"next_seq": int(last["_seq"]) + 1, "last_created_at": last["created_at"]}))
    print(f"sent {sent['n']:,} events ({bad} deliberately broken), {failed['n']} failed; "
          f"position now {start + len(todo):,} of {len(tl):,}")
    return 0 if (failed["n"] == 0 and remaining == 0) else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--speed", type=float, default=0, help="store seconds per real second; 0 = no waiting")
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--until", default=None)
    ap.add_argument("--reset", action="store_true")
    ap.add_argument("--bad-events", type=int, default=0)
    a = ap.parse_args()
    sys.exit(main(a.speed, a.limit, a.until, a.reset, a.bad_events))
