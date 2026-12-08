"""Make a dirty copy of the raw Toy Store files, plus an answer key.

The Maven data is clean, so a data-quality step has nothing to catch on it.
This script copies data/raw to data/raw_dirty and plants known problems in
it. Every planted problem is written to data/raw_dirty/injection_manifest.csv
with the table, the record key, the rule code the validator should raise and
whether the validator should fix the record or reject it.

validate_raw.py later compares what it found with this manifest.

Usage: python scripts/inject_issues.py [--per-type 20] [--seed 42]
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
DIRTY = ROOT / "data" / "raw_dirty"

TABLES = ["orders", "order_items", "order_item_refunds", "products",
          "website_sessions", "website_pageviews"]


def read(name):
    # keep everything as text so the planted problems survive the round trip
    return pd.read_csv(RAW / f"{name}.csv", dtype=str, keep_default_na=False)


def main(per_type, seed):
    rng = np.random.default_rng(seed)
    t = {name: read(name) for name in TABLES}
    manifest = []

    def note(table, key, rule, action, detail):
        manifest.append({"table": table, "record_key": str(key), "rule_code": rule,
                         "expected_action": action, "detail": detail})

    used = {name: set() for name in TABLES}

    def pick(table, n, exclude=()):
        """Random row positions nobody has touched yet."""
        df = t[table]
        pool = np.setdiff1d(np.arange(len(df)), list(used[table] | set(exclude)))
        rows = rng.choice(pool, size=n, replace=False)
        used[table].update(rows.tolist())
        return rows

    o, oi, r, s = t["orders"], t["order_items"], t["order_item_refunds"], t["website_sessions"]

    # rows that other tables point at are risky to break: a rejected order
    # would also orphan its items. Pick orders/items with no refund and
    # sessions with no order, so each planted problem stays a single problem.
    refunded_items = set(r["order_item_id"])
    safe_items = oi.index[~oi["order_item_id"].isin(refunded_items)]
    ordered_sessions = set(o["website_session_id"])
    single_item_orders = oi.groupby("order_id")["order_item_id"].count()
    single_item_orders = set(single_item_orders[single_item_orders == 1].index)
    safe_orders = o.index[o["order_id"].isin(single_item_orders)
                          & ~o["order_id"].isin(oi.loc[oi["order_item_id"].isin(refunded_items), "order_id"])]
    safe_sessions = s.index[~s["website_session_id"].isin(ordered_sessions)]

    def pick_from(table, candidates, n):
        cand = np.setdiff1d(np.asarray(candidates), list(used[table]))
        rows = rng.choice(cand, size=n, replace=False)
        used[table].update(rows.tolist())
        return rows

    extra_rows = {name: [] for name in TABLES}

    # ---- fixes (the validator should repair these and keep the row) ----
    for i in pick_from("orders", safe_orders, per_type):
        ts = pd.Timestamp(o.at[i, "created_at"])
        o.at[i, "created_at"] = ts.strftime("%d/%m/%Y %H:%M:%S")
        note("orders", o.at[i, "order_id"], "DATE_FORMAT", "fix", "created_at as dd/mm/yyyy")

    for i in pick_from("order_items", safe_items, per_type):
        oi.at[i, "price_usd"] = f"${oi.at[i, 'price_usd']}"
        note("order_items", oi.at[i, "order_item_id"], "PRICE_TEXT", "fix", "price with a $ sign")

    for i in pick_from("order_items", safe_items, per_type):
        oi.at[i, "is_primary_item"] = {"1": "yes", "0": "no"}[oi.at[i, "is_primary_item"]]
        note("order_items", oi.at[i, "order_item_id"], "BOOL_FORMAT", "fix", "is_primary_item as yes/no")

    for i in pick_from("website_sessions", safe_sessions, per_type):
        s.at[i, "device_type"] = f"  {s.at[i, 'device_type'].upper()} "
        note("website_sessions", s.at[i, "website_session_id"], "TEXT_FORMAT", "fix", "device_type padded/upper case")

    for i in pick_from("orders", safe_orders, per_type):
        extra_rows["orders"].append(o.loc[i].copy())
        note("orders", o.at[i, "order_id"], "DUP_ROW", "fix", "exact duplicate row removed")

    # ---- rejects (the validator should drop these into rejected_records) ----
    for i in pick_from("orders", safe_orders, per_type):
        o.at[i, "user_id"] = ""
        note("orders", o.at[i, "order_id"], "NULL_REQUIRED", "reject", "user_id missing")

    for i in pick_from("order_items", safe_items, per_type):
        oi.at[i, "price_usd"] = ""
        note("order_items", oi.at[i, "order_item_id"], "NULL_REQUIRED", "reject", "price_usd missing")

    for i in pick_from("order_items", safe_items, per_type):
        oi.at[i, "price_usd"] = f"-{oi.at[i, 'price_usd']}"
        note("order_items", oi.at[i, "order_item_id"], "NEG_AMOUNT", "reject", "negative price")

    for i in pick_from("order_items", safe_items, per_type):
        oi.at[i, "cogs_usd"] = f"-{oi.at[i, 'cogs_usd']}"
        note("order_items", oi.at[i, "order_item_id"], "NEG_AMOUNT", "reject", "negative cost")

    for i in pick_from("order_items", safe_items, per_type):
        dup = oi.loc[i].copy()
        dup["price_usd"] = f"{float(dup['price_usd']) + 1:.2f}"
        extra_rows["order_items"].append(dup)
        note("order_items", oi.at[i, "order_item_id"], "DUP_KEY", "reject", "second row with the same key, different price")

    for i in pick_from("order_items", safe_items, per_type):
        oi.at[i, "order_id"] = str(9_000_000 + i)
        note("order_items", oi.at[i, "order_item_id"], "ORPHAN_KEY", "reject", "order_id not in orders")

    refund_rows = pick("order_item_refunds", per_type * 3)
    for i in refund_rows[:per_type]:
        price = float(oi.loc[oi["order_item_id"] == r.at[i, "order_item_id"], "price_usd"].iloc[0].lstrip("$"))
        r.at[i, "refund_amount_usd"] = f"{price + 25:.2f}"
        note("order_item_refunds", r.at[i, "order_item_refund_id"], "REFUND_GT_PRICE", "reject", "refund above item price")
    for i in refund_rows[per_type:per_type * 2]:
        item_ts = pd.Timestamp(oi.loc[oi["order_item_id"] == r.at[i, "order_item_id"], "created_at"].iloc[0])
        r.at[i, "created_at"] = (item_ts - pd.Timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
        note("order_item_refunds", r.at[i, "order_item_refund_id"], "REFUND_BEFORE_ORDER", "reject", "refund dated before the item")
    for i in refund_rows[per_type * 2:]:
        r.at[i, "order_item_id"] = str(8_000_000 + i)
        note("order_item_refunds", r.at[i, "order_item_refund_id"], "ORPHAN_KEY", "reject", "order_item_id not in order_items")

    # every session has pageviews, so these also leave a few pageviews without
    # a parent; the validator reports those as PARENT_REJECTED, not as misses
    for i in pick_from("website_sessions", safe_sessions, per_type):
        s.at[i, "created_at"] = "not a date"
        note("website_sessions", s.at[i, "website_session_id"], "BAD_DATE", "reject", "created_at unreadable")

    for name, rows in extra_rows.items():
        if rows:
            t[name] = pd.concat([t[name], pd.DataFrame(rows)], ignore_index=True)

    DIRTY.mkdir(parents=True, exist_ok=True)
    for name, df in t.items():
        df.to_csv(DIRTY / f"{name}.csv", index=False)
    m = pd.DataFrame(manifest)
    m.to_csv(DIRTY / "injection_manifest.csv", index=False)
    print(f"Planted {len(m)} problems across {m['rule_code'].nunique()} rule codes")
    print(m.groupby(["table", "rule_code", "expected_action"]).size().to_string())


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--per-type", type=int, default=20)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    main(a.per_type, a.seed)
