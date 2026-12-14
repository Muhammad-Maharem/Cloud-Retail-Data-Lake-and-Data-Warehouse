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

Usage: python scripts/validate_raw.py --source raw|raw_dirty|initial [--run-id ID]
Exit code 1 if any table fails reconciliation, or if the answer-key score is below 100%.
"""
import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from dq_rules import SPEC, Table, parent_keys, refund_rules

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "processed"
DQ = OUT / "_dq"

def main(source, run_id):
    src = ROOT / "data" / source
    run_id = run_id or f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    OUT.mkdir(parents=True, exist_ok=True)
    DQ.mkdir(parents=True, exist_ok=True)

    tables = {}
    for name, spec in SPEC.items():
        t = Table(name, run_id, path=src / f"{name}.csv")
        t.drop_exact_duplicates()
        t.standardize(spec)
        t.required(spec["required"])
        t.duplicate_keys(spec["key"])
        t.negative_amounts(spec.get("money", []))
        for fk, parent in spec.get("parents", {}).items():
            t.foreign_keys(fk, parent, *parent_keys(tables[parent]))
        if name == "order_item_refunds":
            refund_rules(t, tables["order_items"].df)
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
            keep.insert(0, "source_file", t.src.loc[r.index].values)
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
                   unexplained_diff=int(recon.unexplained_diff.abs().sum()),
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
    ap.add_argument("--source", default="raw", choices=["raw", "raw_dirty", "initial"])
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args()
    sys.exit(main(a.source, a.run_id))
