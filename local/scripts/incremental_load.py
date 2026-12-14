"""Incremental load: add only the new rows to the ODS, with the same data-quality rules.

Two ways to find "new":

  --from landing   (default) the micro-batch files the Kafka consumer wrote to
                   data/landing/<table>/*.csv. Each file is loaded once: its name goes
                   into ops.processed_files, and then (if the folder allows it) the file
                   is moved to data/landing/_processed/<run_id>/.
  --from source    the classic watermark query: rows in data/stream_source/<table>.csv
                   whose created_at is after the table's watermark (and up to --until).

Each table goes through the rules in dq_rules.py, parents first, and then:
  - a key that is already in the ODS with the same values is a replay (Kafka delivers
    at least once) and is skipped; with different values it is rejected as DUP_KEY
  - a child whose parent hasn't arrived yet is not rejected straight away. It waits in
    ops.pending_records and is tried again on the next run. After MAX_ATTEMPTS runs it
    is rejected as ORPHAN_KEY.
  - a child whose parent was rejected is rejected as PARENT_REJECTED

Clean rows are appended to ods.<table> with _run_id, _source_file and _loaded_at.
dq.reconciliation gets one row per table:
    rows_in = loaded + rejected + duplicates/replays + pending   (unexplained_diff must be 0)
ops.watermark moves forward and ops.load_log records the run.

Usage:
  python scripts/incremental_load.py                         # from the Kafka landing files
  python scripts/incremental_load.py --from source --until 2015-01-15
Exit code 0 when everything reconciles, 1 otherwise. 0 rows to load is not an error.
"""
import argparse
import json
import os
import re
import shutil
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from dq_rules import SPEC, Table, refund_rules
from load_to_ods import fix_null_columns

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "data" / "landing"
STREAM_SOURCE = ROOT / "data" / "stream_source"
DB_PATH = Path(os.environ.get("DUCKDB_PATH", ROOT / "data" / "warehouse" / "toystore.duckdb"))
MAX_ATTEMPTS = 3
LINEAGE = ["_run_id", "_source_file", "_loaded_at"]


def key_set(con, table, col):
    return set(con.execute(f"SELECT DISTINCT {col} FROM ods.{table} WHERE {col} IS NOT NULL").fetchnumpy()[col].astype(int))


def comparable(df, cols):
    """Values as plain strings, so a row from the ODS and a re-delivered row compare equal."""
    out = pd.DataFrame(index=df.index)
    for c in cols:
        s = df[c]
        na = s.isna()
        if pd.api.types.is_datetime64_any_dtype(s):
            vals = s.dt.strftime("%Y-%m-%d %H:%M:%S")
        elif pd.api.types.is_bool_dtype(s) or str(s.dtype) == "boolean":
            vals = s.astype("Int64").astype(str)
        elif pd.api.types.is_numeric_dtype(s):
            vals = s.astype(float).round(2).astype(str)
        else:
            vals = s.astype(str)
        out[c] = vals.where(~na, "<NA>")
    return out.fillna("<NA>")


def read_new_rows(con, name, mode, until):
    """Return (raw frame of strings, source file per row, files used)."""
    frames, srcs, files = [], [], []
    if mode == "landing":
        done = {r[0] for r in con.execute("SELECT file_name FROM ops.processed_files WHERE table_name = ?", [name]).fetchall()}
        for f in sorted((LANDING / name).glob("*.csv")):
            if f.name in done:
                continue
            df = pd.read_csv(f, dtype=str, keep_default_na=False)
            frames.append(df)
            srcs.append(pd.Series(f.name, index=df.index))
            files.append(f)
    else:
        f = STREAM_SOURCE / f"{name}.csv"
        if f.exists():
            df = pd.read_csv(f, dtype=str, keep_default_na=False)
            wm = con.execute("SELECT last_created_at FROM ops.watermark WHERE table_name = ?", [name]).fetchone()
            ts = pd.to_datetime(df["created_at"], errors="coerce")
            keep = ts.isna() | (ts > pd.Timestamp(wm[0]) if wm and wm[0] is not None else True)
            if until:
                keep &= ts.isna() | (ts <= pd.Timestamp(until))
            df = df[keep]
            frames.append(df)
            srcs.append(pd.Series(f"{f.name}@watermark", index=df.index))
    return frames, srcs, files


def main(mode, until, run_id):
    run_id = run_id or f"inc-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    con = duckdb.connect(str(DB_PATH))
    if not con.execute("SELECT count(*) FROM information_schema.tables WHERE table_schema='ops' AND table_name='watermark'").fetchone()[0]:
        print("No initial load found (ops.watermark is missing). Run the initial load first.")
        con.close()
        return 1
    con.execute("CREATE TABLE IF NOT EXISTS ops.processed_files (table_name VARCHAR, file_name VARCHAR, "
                "run_id VARCHAR, processed_at TIMESTAMP)")
    con.execute("ALTER TABLE dq.reconciliation ADD COLUMN IF NOT EXISTS rows_pending BIGINT DEFAULT 0")
    for t in ("dq.dq_issues", "dq.rejected_records"):
        fix_null_columns(con, t)
    pending_all = con.execute("SELECT * FROM ops.pending_records").df()
    con.execute("BEGIN TRANSACTION")  # all or nothing: a failed run leaves the ODS as it was
    committed = False
    try:
        now = con.execute("SELECT current_timestamp AT TIME ZONE 'UTC'").fetchone()[0]  # same clock as load_to_ods

        batch_tables, recon, issues, rejected, new_pending, logs, used_files = {}, [], [], [], [], [], []
        for name, spec in SPEC.items():
            key = spec["key"]
            frames, srcs, files = read_new_rows(con, name, mode, until)
            used_files += files
            attempts = [pd.Series(0, index=f.index) for f in frames]
            first_runs = [pd.Series(run_id, index=f.index) for f in frames]
            p = pending_all[pending_all.table_name == name]
            if len(p):
                pf = pd.DataFrame([json.loads(r) for r in p.raw_record]).astype(str).replace({"None": ""})
                frames.append(pf)
                srcs.append(pd.Series(p.source_file.values, index=pf.index))
                attempts.append(pd.Series(p.attempts.values, index=pf.index))
                first_runs.append(pd.Series(p.first_run_id.values, index=pf.index))
            frames = [f for f in frames if len(f)]
            if not frames:
                continue
            keep = [i for i, f in enumerate(srcs) if len(f)]
            raw = pd.concat(frames, ignore_index=True)
            src = pd.concat([srcs[i] for i in keep], ignore_index=True)
            att = pd.concat([attempts[i] for i in keep], ignore_index=True)
            first_run = pd.concat([first_runs[i] for i in keep], ignore_index=True)

            t = Table(name, run_id, raw=raw, source_files=src)
            t.drop_exact_duplicates()
            t.standardize(spec)
            t.required(spec["required"])
            t.duplicate_keys(key)

            # replays and conflicts against what is already loaded
            loaded_keys = key_set(con, name, key)
            hit = t.df[key].isin(loaded_keys)
            replay = pd.Series(False, index=t.df.index)
            if hit.any():
                ods_data_cols = [r[0] for r in con.execute(f"DESCRIBE ods.{name}").fetchall() if r[0] not in LINEAGE]
                cols = [c for c in ods_data_cols if c in t.df.columns]
                quoted_cols = ", ".join(f'"{c}"' for c in cols)
                old = con.execute(f"SELECT {quoted_cols} FROM ods.{name} WHERE {key} IN ("
                                  + ",".join(str(int(k)) for k in t.df.loc[hit, key]) + ")").df()
                new_c = comparable(t.df.loc[hit], cols)
                old_c = comparable(old, cols).set_index(old[key].astype(int).values)
                same = pd.Series([(new_c.loc[i].values == old_c.loc[int(k)].values).all()
                                  for i, k in zip(new_c.index, t.df.loc[hit, key])], index=new_c.index)
                replay.loc[same[same].index] = True
                t.log(replay, "DUP_ROW", "fix", "already loaded in an earlier run (replayed event), skipped")
                t.df = t.df[~replay]
                t.reject(hit & ~replay.reindex(hit.index, fill_value=False), "DUP_KEY",
                         f"{key} already loaded with different values")
            n_replay = int(replay.sum())

            t.negative_amounts(spec.get("money", []))

            # foreign keys: parents in the ODS or in this batch
            waiting = pd.Series(False, index=t.df.index)
            for fk, parent in spec.get("parents", {}).items():
                pk = SPEC[parent]["key"]
                clean = key_set(con, parent, pk)
                seen = set(clean)
                if parent in batch_tables:
                    pb = batch_tables[parent]
                    clean |= set(pb.df[pk].dropna().astype(int))
                    seen |= set(pd.to_numeric(pb.raw[pk], errors="coerce").dropna().astype(int))
                rej = con.execute("SELECT record_key FROM dq.rejected_records WHERE table_name = ?", [parent]).fetchnumpy()["record_key"]
                rejected_keys = set(pd.to_numeric(pd.Series(rej, dtype=object), errors="coerce").dropna().astype(int)) | (seen - clean)
                vals = t.df[fk]
                has = vals.notna()
                t.reject(has & vals.isin(rejected_keys) & ~vals.isin(clean), "PARENT_REJECTED",
                         f"{fk} points to a rejected {parent} row")
                vals = t.df[fk]
                missing = vals.notna() & ~vals.isin(clean)
                tries = att.loc[t.df.index] + 1
                t.reject(missing & (tries >= MAX_ATTEMPTS), "ORPHAN_KEY",
                         f"{fk} not found in {parent} after {MAX_ATTEMPTS} runs")
                missing = t.df[fk].notna() & ~t.df[fk].isin(clean)
                waiting = waiting.reindex(t.df.index, fill_value=False) | missing

            if waiting.any():
                idx = waiting[waiting].index
                for i in idx:
                    new_pending.append(dict(table_name=name, source_file=src.loc[i], first_run_id=first_run.loc[i],
                                            attempts=int(att.loc[i]) + 1,
                                            raw_record=json.dumps({c: ("" if pd.isna(v) else v) for c, v in raw.loc[i].items()})))
                t.df = t.df.drop(index=idx)

            if name == "order_item_refunds" and len(t.df):
                items = con.execute("SELECT order_item_id, price_usd, created_at FROM ods.order_items WHERE order_item_id IN ("
                                    + ",".join(str(int(k)) for k in t.df["order_item_id"].dropna()) + ")").df()
                if "order_items" in batch_tables:
                    items = pd.concat([items, batch_tables["order_items"].df[["order_item_id", "price_usd", "created_at"]]])
                items["order_item_id"] = items["order_item_id"].astype("Int64")
                refund_rules(t, items)

            # append the clean rows
            out = t.df.copy()
            out["_run_id"] = run_id
            out["_source_file"] = src.loc[out.index].values
            out["_loaded_at"] = now
            if len(out):
                ods_cols = [r[0] for r in con.execute(f"DESCRIBE ods.{name}").fetchall()]
                con.register("batch_df", out[ods_cols])
                con.execute(f"INSERT INTO ods.{name} SELECT * FROM batch_df")
                con.unregister("batch_df")
            batch_tables[name] = t

            n_rej = sum(len(r) for r in t.rejected)
            n_wait = int(waiting.sum())
            recon.append(dict(run_id=run_id, table_name=name, rows_in=len(raw), rows_loaded=len(out),
                              rows_rejected=n_rej, rows_duplicate_removed=t.removed_dups + n_replay,
                              unexplained_diff=len(raw) - len(out) - n_rej - t.removed_dups - n_replay - n_wait,
                              rows_pending=n_wait))
            issues += t.issues
            for r in t.rejected:
                k = r[["rule_code", "reason"]].copy()
                k.insert(0, "record_key", r[key].astype(str))
                k.insert(0, "source_file", src.loc[r.index].values)
                k.insert(0, "table_name", name)
                k.insert(0, "run_id", run_id)
                k["raw_record"] = r.drop(columns=["rule_code", "reason"]).to_json(orient="records", lines=True).splitlines()
                rejected.append(k)
            logs.append(dict(name=name, files=len(files), rows_in=len(raw), loaded=len(out), rejected=n_rej,
                             replay=t.removed_dups + n_replay, pending=n_wait))

        if not recon:
            print("Nothing new to load.")
            return 0

        # dq tables, pending queue, watermark, load log
        recon = pd.DataFrame(recon)
        con.register("r", recon)
        con.execute("INSERT INTO dq.reconciliation BY NAME SELECT * FROM r")
        if issues:
            con.register("i", pd.DataFrame(issues))
            con.execute("INSERT INTO dq.dq_issues BY NAME SELECT * FROM i")
        if rejected:
            con.register("j", pd.concat(rejected, ignore_index=True))
            con.execute("INSERT INTO dq.rejected_records BY NAME SELECT * FROM j")
        done_tables = list(recon.table_name)
        con.execute("DELETE FROM ops.pending_records WHERE table_name IN (" + ",".join(f"'{t}'" for t in done_tables) + ")")
        if new_pending:
            con.register("np_", pd.DataFrame(new_pending))
            con.execute("INSERT INTO ops.pending_records BY NAME SELECT * FROM np_")
        for name in done_tables:
            con.execute(f"""UPDATE ops.watermark SET last_created_at = greatest(last_created_at,
                                (SELECT max(created_at)::TIMESTAMP FROM ods.{name} WHERE _run_id = ?)),
                            last_run_id = ? WHERE table_name = ?""", [run_id, run_id, name])
        for l in logs:
            con.execute("""INSERT INTO ops.load_log SELECT ?, 'incremental', ?, ?, ?, ?, ?, ?, ?,
                           (SELECT last_created_at FROM ops.watermark WHERE table_name = ?), ?""",
                        [run_id, l["name"], l["files"], l["rows_in"], l["loaded"], l["rejected"], l["replay"], l["pending"], l["name"], now])
        for f in used_files:
            con.execute("INSERT INTO ops.processed_files VALUES (?, ?, ?, ?)",
                        [f.parent.name, f.name, run_id, now])
        con.execute("COMMIT")
        committed = True
    finally:
        if not committed:
            try:
                con.execute("ROLLBACK")
            except duckdb.Error:
                pass
        con.close()

    # tidy up: move loaded files out of the way. Not needed for correctness, because
    # ops.processed_files already remembers them, so a folder we can't write to is only a warning.
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    moved = 0
    for f in used_files:
        try:
            (LANDING / "_processed" / safe_run_id / f.parent.name).mkdir(parents=True, exist_ok=True)
            shutil.move(str(f), LANDING / "_processed" / safe_run_id / f.parent.name / f.name)
            moved += 1
        except OSError as e:
            print(f"note: could not move {f.name} ({e.strerror}); it stays in landing and is skipped next time")
            break

    print(recon.to_string(index=False))
    ok = int(recon.unexplained_diff.abs().sum()) == 0
    print(json.dumps(dict(run_id=run_id, mode=mode, files=len(used_files), rows_in=int(recon.rows_in.sum()),
                          rows_loaded=int(recon.rows_loaded.sum()), rows_rejected=int(recon.rows_rejected.sum()),
                          rows_pending=int(recon.rows_pending.sum()), reconciled=ok), indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="mode", default="landing", choices=["landing", "source"])
    ap.add_argument("--until", default=None, help="with --from source: load rows up to this timestamp")
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args()
    sys.exit(main(a.mode, a.until, a.run_id))
