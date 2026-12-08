"""Split the raw files into the history we load once and the "new" data we replay later.

The Maven files are a closed dataset (March 2012 to March 2015), so to show an
initial load followed by incremental loads we pretend the store went live with
everything before the cutoff, and that the rest arrives afterwards as events.

  data/initial/<table>.csv        rows created before the cutoff  -> initial load
  data/stream_source/<table>.csv  rows created on or after it     -> replayed through Kafka

products is small and has no events, so it goes to initial in full.
A refund made after the cutoff for an item bought before it goes to the stream,
which is the case that forces the fact table to update rows it already has.

Usage: python scripts/split_initial_incremental.py [--cutoff 2015-01-01]
"""
import argparse
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
TABLES = ["products", "website_sessions", "website_pageviews", "orders", "order_items", "order_item_refunds"]


def main(cutoff):
    src = ROOT / "data" / "raw"
    init_dir, stream_dir = ROOT / "data" / "initial", ROOT / "data" / "stream_source"
    init_dir.mkdir(parents=True, exist_ok=True)
    stream_dir.mkdir(parents=True, exist_ok=True)
    cut = pd.Timestamp(cutoff)
    for t in TABLES:
        df = pd.read_csv(src / f"{t}.csv", dtype=str, keep_default_na=False)
        if t == "products":
            df.to_csv(init_dir / f"{t}.csv", index=False)
            print(f"{t:20s} initial {len(df):>9,}  stream {0:>8,}")
            continue
        late = pd.to_datetime(df["created_at"], errors="coerce") >= cut
        df[~late].to_csv(init_dir / f"{t}.csv", index=False)
        df[late].to_csv(stream_dir / f"{t}.csv", index=False)
        print(f"{t:20s} initial {int((~late).sum()):>9,}  stream {int(late.sum()):>8,}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoff", default="2015-01-01")
    main(ap.parse_args().cutoff)
