"""Data-quality rules shared by the full load (validate_raw.py) and the incremental load.

SPEC lists the six tables, parents first, with their key, column types, required
columns and foreign keys. Table runs the rules on one table and keeps a log of
every issue and every rejected row. See validate_raw.py for the rule codes.
"""
from pathlib import Path

import numpy as np
import pandas as pd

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

    def __init__(self, name, run_id, path=None, raw=None, source_files=None):
        """Read one CSV (path) or take a frame of string columns (raw).

        source_files: optional Series, same index as raw, naming the file each row came from.
        """
        self.name, self.run_id = name, run_id
        if raw is None:
            raw = pd.read_csv(path, dtype=str, keep_default_na=False)
        raw = raw.reset_index(drop=True)
        self.src = (source_files.reset_index(drop=True) if source_files is not None
                    else pd.Series(Path(path).name, index=raw.index))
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
        idx = mask[mask].index
        keys = self.raw.loc[idx, SPEC[self.name]["key"]].astype(str)
        for k, f in zip(keys, self.src.loc[idx]):
            self.issues.append(dict(run_id=self.run_id, table_name=self.name, source_file=f,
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
            bad_int = (num.isna() | (num % 1 != 0)) & df[c].notna()
            self.reject(bad_int, "BAD_NUMBER", f"{c} is not a whole number")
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

    def foreign_keys(self, fk, parent_table, clean_keys, seen_keys):
        """clean_keys: parent keys that were loaded; seen_keys: parent keys that arrived at all."""
        vals = self.df[fk]
        has = vals.notna()
        ok = vals.isin(clean_keys)
        orphan = has & ~ok & ~vals.isin(seen_keys)
        parent_gone = has & ~ok & vals.isin(seen_keys)
        self.reject(orphan, "ORPHAN_KEY", f"{fk} not found in {parent_table}")
        self.reject(parent_gone, "PARENT_REJECTED", f"{fk} points to a rejected {parent_table} row")


def parent_keys(parent):
    """(clean, seen) key sets of a parent Table, for foreign_keys()."""
    pk = SPEC[parent.name]["key"]
    clean = set(parent.df[pk].dropna().astype(int))
    seen = set(pd.to_numeric(parent.raw[pk], errors="coerce").dropna().astype(int))
    return clean, seen


def refund_rules(refunds, items_df):
    """items_df: clean order items (order_item_id, price_usd, created_at) the refunds may point to."""
    it = items_df.drop_duplicates("order_item_id").set_index("order_item_id")[["price_usd", "created_at"]]
    it.columns = ["price_usd", "created_at_item"]
    j = refunds.df.join(it, on="order_item_id")
    refunds.reject(j["refund_amount_usd"] > j["price_usd"] + 0.005, "REFUND_GT_PRICE", "refund above the item price")
    j = j.loc[refunds.df.index]
    refunds.reject(j["created_at"] < j["created_at_item"], "REFUND_BEFORE_ORDER", "refund dated before the order item")
