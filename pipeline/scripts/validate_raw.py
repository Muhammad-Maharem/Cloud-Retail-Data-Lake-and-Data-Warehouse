"""Clean and validate the raw Toy Store files with pandas and NumPy.

Reads the six CSV files from data/<source>/, runs the data-quality rules from
the project documentation (section 4.6 and 4.7), and writes:

  data/processed/<table>.parquet               clean rows, typed
  data/processed/_dq/rejected_records.parquet  every rejected row, with its rule code and reason
  data/processed/_dq/dq_issues.parquet         every issue found, fixed or rejected
  data/processed/_dq/reconciliation.parquet    rows in = rows loaded + rows rejected, per table
  data/processed/_dq/dq_summary.json           totals, and the answer-key score when a manifest exists

Rule codes
  fix:    DATE_FORMAT, PRICE_TEXT, BOOL_FORMAT, TEXT_FORMAT, DUP_ROW (exact duplicate removed)
  reject: NULL_REQUIRED, BAD_DATE, BAD_NUMBER, BAD_BOOL, DUP_KEY, NEG_AMOUNT,
          REFUND_GT_PRICE, REFUND_BEFORE_ORDER, ORPHAN_KEY, PARENT_REJECTED

Usage: python scripts/validate_raw.py --source raw|raw_dirty [--run-id ID]
Exit code 1 if any table fails reconciliation, or if the answer-key score is below 100%.
"""
import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "processed"
DQ = OUT / "_dq"

# parents first, so children can check their foreign keys against clean parents
SPEC = {
    "products": dict(key="product_id", ints=["product_id"], dates=["created_at"],
                     required=["product_id", "created_at", "product_name"]),
    "website_sessions": dict(key="website_session_id", ints=["website_session_id", "user_id"],
                             dates=["created_at"], bools=["is_repeat_session"],
                             text=["utm_source", "utm_campaign", "utm_content", "device_type"],
                             required=["website_session_id", "created_at", "user_id", "is_repeat_session", "device_type"]),
    "website_pageviews": dict(key="website_pageview_id", ints=["website_pageview_id", "website_session_id"],
                              dates=["created_at"], required=["website_pageview_id", "created_at", "website_session_id", "pageview_url"],
                              parents={"website_session_id": "website_sessions"}),
    "orders": dict(key="order_id", ints=["order_id", "website_session_id", "user_id", "primary_product_id", "items_purchased"],
                   dates=["created_at"], money=["price_usd", "cogs_usd"],
                   required=["order_id", "created_at", "website_session_id", "user_id", "price_usd", "cogs_usd"],
                   parents={"website_session_id": "website_sessions", "primary_product_id": "products"}),
    "order_items": dict(key="order_item_id", ints=["order_item_id", "order_id", "product_id"], dates=["created_at"],
                        bools=["is_primary_item"], money=["price_usd", "cogs_usd"],
                        required=["order_item_id", "created_at", "order_id", "product_id", "is_primary_item", "price_usd", "cogs_usd"],
                        parents={"order_id": "orders", "product_id": "products"}),
    "order_item_refunds": dict(key="order_item_refund_id", ints=["order_item_refund_id", "order_item_id", "order_id"],
                               dates=["created_at"], money=["refund_amount_usd"],
                               required=["order_item_refund_id", "created_at", "order_item_id", "refund_amount_usd"],
                               parents={"order_item_id": "order_items"}),
}
BOOL_MAP = {"1": True, "0": False, "true": True, "false": False, "yes": True, "no": False, "y": True, "n": False}


class Table:
    """One source table moving through the rules, with its issue log."""

    def __init__(self, name, path, run_id):
        self.name, self.path, self.run_id = name, path, run_id
        raw = pd.read_csv(path, dtype=str, keep_default_na=False)
        raw = raw.apply(lambda c: c.str.strip())
        raw = raw.replace({"": np.nan, "NULL": np.nan, "null": np.nan})
        self.raw = raw
        self.df = raw.copy()
        self.rows_in = len(raw)
        self.issues = []          # dicts
        self.rejected = []        # DataFrames of raw rows with rule info
        self.removed_dups = 0

    def log(self, mask, rule, action, reason):
        mask = mask.fillna(False).astype(bool)
        if not mask.any():
            return
        keys = self.raw.loc[mask[mask].index, SPEC[self.name]["key"]].astype(str)
        for k in keys:
            self.issues.append(dict(run_id=self.run_id, table_name=self.name, source_file=self.path.name,
                                    record_key=k, rule_code=rule, action=action, reason=reason))

    def reject(self, mask, rule, reason):
        mask = mask.reindex(self.df.index, fill_value=False).astype(bool)
        if not mask.any():
            return
        self.log(mask, rule, "reject", reason)
        rows = self.raw.loc[mask[mask].index].copy()
        rows.insert(0, "rule_code", rule)
        rows.insert(1, "reason", reason)
        self.rejected.append(rows)
        self.df = self.df.drop(index=mask[mask].index)

    # --- steps -----------------------------------------------------------
    def drop_exact_duplicates(self):
        dup = self.df.duplicated(keep="first")
        self.log(dup, "DUP_ROW", "fix", "exact duplicate row removed")
        self.removed_dups = int(dup.sum())
        self.df = self.df[~dup]

    def standardize(self, spec):
        df = self.df
        for c in spec.get("dates", []):
            iso = pd.to_datetime(df[c], format="%Y-%m-%d %H:%M:%S", errors="coerce")
            alt = pd.to_datetime(df[c], format="%d/%m/%Y %H:%M:%S", errors="coerce")
            fixed = iso.isna() & alt.notna()
            self.log(fixed, "DATE_FORMAT", "fix", f"{c} converted from dd/mm/yyyy")
            df[c] = iso.fillna(alt)
            bad = df[c].isna() & self.raw.loc[df.index, c].notna()
            self.reject(bad, "BAD_DATE", f"{c} is not a valid timestamp")
            df = self.df
        for c in spec.get("money", []):
            txt = df[c]
            cleaned = txt.str.replace(r"[$,\s]", "", regex=True)
            had_text = txt.notna() & (cleaned != txt)
            self.log(had_text, "PRICE_TEXT", "fix", f"{c} had currency text")
            num = pd.to_numeric(cleaned, errors="coerce")
            self.reject(num.isna() & txt.notna(), "BAD_NUMBER", f"{c} is not a number")
            df = self.df
            df[c] = np.round(num.loc[df.index].astype(float), 2)
        for c in spec.get("ints", []):
            num = pd.to_numeric(df[c], errors="coerce")
            self.reject(num.isna() & df[c].notna(), "BAD_NUMBER", f"{c} is not a whole number")
            df = self.df
            df[c] = num.loc[df.index].astype("Int64")
        for c in spec.get("bools", []):
            low = df[c].str.lower()
            mapped = low.map(BOOL_MAP)
            self.log(low.isin(["true", "false", "yes", "no", "y", "n"]), "BOOL_FORMAT", "fix", f"{c} converted to 0/1")
            self.reject(mapped.isna() & df[c].notna(), "BAD_BOOL", f"{c} is not a boolean")
            df = self.df
            df[c] = mapped.loc[df.index].astype("boolean")
        for c in spec.get("text", []):
            norm = df[c].str.strip().str.lower()
            changed = df[c].notna() & (norm != self.raw.loc[df.index, c])
            self.log(changed, "TEXT_FORMAT", "fix", f"{c} trimmed and lower-cased")
            df[c] = norm
        self.df = df

    def required(self, cols):
        miss = self.df[cols].isna().any(axis=1)
        self.reject(miss, "NULL_REQUIRED", "missing value in a required column")

    def duplicate_keys(self, key):
        dup = self.df.duplicated(subset=[key], keep="first")
        self.reject(dup, "DUP_KEY", f"{key} appears more than once with different values")

    def negative_amounts(self, cols):
        if cols:
            neg = (self.df[cols] < 0).any(axis=1)
            self.reject(neg, "NEG_AMOUNT", "negative price, cost or amount")

    def foreign_keys(self, fk, parent_table, tables):
        parent = tables[parent_table]
        pk = SPEC[parent_table]["key"]
        clean_keys = set(parent.df[pk].dropna().astype(int))
        seen_keys = set(pd.to_numeric(parent.raw[pk], errors="coerce").dropna().astype(int))
        vals = self.df[fk]
        has = vals.notna()
        ok = vals.isin(clean_keys)
        orphan = has & ~ok & ~vals.isin(seen_keys)
        parent_gone = has & ~ok & vals.isin(seen_keys)
        self.reject(orphan, "ORPHAN_KEY", f"{fk} not found in {parent_table}")
        self.reject(parent_gone, "PARENT_REJECTED", f"{fk} points to a rejected {parent_table} row")


def refund_rules(refunds, items):
    it = items.df.set_index("order_item_id")[["price_usd", "created_at"]]
    it.columns = ["price_usd", "created_at_item"]
    j = refunds.df.join(it, on="order_item_id")
    refunds.reject(j["refund_amount_usd"] > j["price_usd"] + 0.005, "REFUND_GT_PRICE", "refund above the item price")
    j = j.loc[refunds.df.index]
    refunds.reject(j["created_at"] < j["created_at_item"], "REFUND_BEFORE_ORDER", "refund dated before the order item")


def main(source, run_id):
    src = ROOT / "data" / source
    run_id = run_id or f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    OUT.mkdir(parents=True, exist_ok=True)
    DQ.mkdir(parents=True, exist_ok=True)

    tables = {}
    for name, spec in SPEC.items():
        t = Table(name, src / f"{name}.csv", run_id)
        t.drop_exact_duplicates()
        t.standardize(spec)
        t.required(spec["required"])
        t.duplicate_keys(spec["key"])
        t.negative_amounts(spec.get("money", []))
        for fk, parent in spec.get("parents", {}).items():
            t.foreign_keys(fk, parent, tables)
        if name == "order_item_refunds":
            refund_rules(t, tables["order_items"])
        tables[name] = t

    recon, issues, rejected = [], [], []
    for name, t in tables.items():
        t.df.to_parquet(OUT / f"{name}.parquet", index=False)
        n_rej = sum(len(r) for r in t.rejected)
        recon.append(dict(run_id=run_id, table_name=name, rows_in=t.rows_in, rows_loaded=len(t.df),
                          rows_rejected=n_rej, rows_duplicate_removed=t.removed_dups,
                          unexplained_diff=t.rows_in - len(t.df) - n_rej - t.removed_dups))
        issues += t.issues
        for r in t.rejected:
            keep = r[["rule_code", "reason"]].copy()
            keep.insert(0, "record_key", r[SPEC[name]["key"]].astype(str))
            keep.insert(0, "source_file", t.path.name)
            keep.insert(0, "table_name", name)
            keep.insert(0, "run_id", run_id)
            keep["raw_record"] = r.drop(columns=["rule_code", "reason"]).to_json(orient="records", lines=True).splitlines()
            rejected.append(keep)

    recon = pd.DataFrame(recon)
    issues = pd.DataFrame(issues, columns=["run_id", "table_name", "source_file", "record_key", "rule_code", "action", "reason"])
    rejected = (pd.concat(rejected, ignore_index=True) if rejected else
                pd.DataFrame(columns=["run_id", "table_name", "source_file", "record_key", "rule_code", "reason", "raw_record"]))
    recon.to_parquet(DQ / "reconciliation.parquet", index=False)
    issues.to_parquet(DQ / "dq_issues.parquet", index=False)
    rejected.to_parquet(DQ / "rejected_records.parquet", index=False)

    summary = dict(run_id=run_id, source=source,
                   rows_in=int(recon.rows_in.sum()), rows_loaded=int(recon.rows_loaded.sum()),
                   rows_rejected=int(recon.rows_rejected.sum()),
                   rows_duplicate_removed=int(recon.rows_duplicate_removed.sum()),
                   unexplained_diff=int(recon.unexplained_diff.sum()),
                   issues_by_rule=issues.groupby(["rule_code", "action"]).size().rename("n").reset_index().to_dict("records"))

    manifest_path = src / "injection_manifest.csv"
    ok = summary["unexplained_diff"] == 0
    if manifest_path.exists():
        m = pd.read_csv(manifest_path, dtype=str)
        found = issues.assign(expected_action=issues["action"])[["table_name", "record_key", "rule_code", "expected_action"]]
        found = found.rename(columns={"table_name": "table"}).drop_duplicates()
        hit = m.merge(found, on=["table", "record_key", "rule_code", "expected_action"], how="left", indicator=True)
        detected = int((hit["_merge"] == "both").sum())
        extra = issues.merge(m.rename(columns={"table": "table_name"})[["table_name", "record_key"]],
                             on=["table_name", "record_key"], how="left", indicator=True)
        extra = extra[extra["_merge"] == "left_only"]
        summary["answer_key"] = dict(planted=len(m), detected=detected,
                                     detection_rate=round(detected / len(m) * 100, 2),
                                     missed=hit.loc[hit["_merge"] != "both", ["table", "record_key", "rule_code"]].to_dict("records"),
                                     knock_on_issues=extra.groupby("rule_code").size().to_dict())
        ok = ok and detected == len(m)
        hit.drop(columns="_merge").to_csv(DQ / "answer_key_check.csv", index=False)

    (DQ / "dq_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(recon.to_string(index=False))
    print(json.dumps({k: v for k, v in summary.items() if k != "issues_by_rule"}, indent=2, default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default="raw", choices=["raw", "raw_dirty"])
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args()
    sys.exit(main(a.source, a.run_id))
