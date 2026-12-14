"""Write docs/dashboard_data.json: the small, aggregated data the Lovable web dashboard is built from.

It reads the same Parquet snapshot as the Streamlit dashboard (local/dashboard/snapshot/), so both show
the same numbers. Run it after scripts/export_dashboard_snapshot.py:

    python scripts/export_web_data.py
"""
import json
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent          # local/
SNAPSHOT = ROOT / "dashboard" / "snapshot"
OUT = ROOT.parent / "docs" / "dashboard_data.json"

CHANNEL = """CASE WHEN s.website_session_id IS NULL THEN 'Unknown'
                  WHEN s.utm_source IS NULL AND s.http_referer IS NULL THEN 'Direct'
                  WHEN s.utm_source IS NULL THEN 'Organic Search'
                  WHEN s.utm_source = 'socialbook' THEN 'Paid Social'
                  ELSE 'Paid Search' END"""

con = duckdb.connect()
for f in SNAPSHOT.glob("*.parquet"):
    schema, table = f.stem.split(".", 1)
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    p = f.as_posix().replace("'", "''")
    con.execute(f"CREATE VIEW {schema}.{table} AS SELECT * FROM read_parquet('{p}')")

items = con.sql(f"""
    SELECT f.order_id, d.date_day, f.order_time_key AS t, p.product_name AS product, v.device_type AS device,
           {CHANNEL} AS channel, CAST(f.price_usd AS DOUBLE) AS gross, CAST(f.refund_amount_usd AS DOUBLE) AS refund,
           CAST(f.net_revenue_usd AS DOUBLE) AS net, CAST(f.gross_margin_usd AS DOUBLE) AS margin
    FROM main_dwh.fact_order_items f
    JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
    JOIN main_dwh.dim_product p USING (product_key)
    JOIN main_dwh.dim_device v USING (device_key)
    LEFT JOIN ods.orders o USING (order_id)
    LEFT JOIN ods.website_sessions s ON o.website_session_id = s.website_session_id""").df()
items["date_day"] = pd.to_datetime(items.date_day)
items["m"] = items.date_day.dt.strftime("%Y-%m")
items["ref"] = (items.refund > 0).astype(int)

totals = dict(net=round(items.net.sum(), 2), gross=round(items.gross.sum(), 2), orders=int(items.order_id.nunique()),
              items=len(items), refund=round(items.refund.sum(), 2), margin=round(items.margin.sum(), 2),
              refundRate=round(float(items.ref.mean()), 4))
totals["aov"] = round(totals["gross"] / totals["orders"], 2) if totals["orders"] else 0.0

mon = items.groupby("m").agg(net=("net", "sum"), orders=("order_id", "nunique"), items=("net", "size"),
                              refund=("refund", "sum"), margin=("margin", "sum"), gross=("gross", "sum")).reset_index()
months = [[r.m, round(r.net), r.orders, r["items"], round(r.refund), round(r.margin), round(r.gross)]
          for _, r in mon.iterrows()]


def by(col):
    g = items.groupby(col).agg(net=("net", "sum"), orders=("order_id", "nunique"), items=("net", "size"),
                               refunded=("ref", "sum"), margin=("margin", "sum"), gross=("gross", "sum")).reset_index()
    return [[r[col], round(r.net), int(r.orders), int(r["items"]), int(r.refunded), round(r.margin), round(r.gross)]
            for _, r in g.sort_values("net", ascending=False).iterrows()]


quarters = [[q, ch, int(se), int(o), round(rev)] for q, ch, se, o, rev in con.sql(f"""
    SELECT strftime(s.created_at, '%Y') || '-Q' || quarter(s.created_at), {CHANNEL}, COUNT(*), COUNT(o.order_id),
           COALESCE(SUM(o.price_usd), 0)
    FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id) GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()]

items["h"] = (items.t // 100).astype(int)
items["wd"] = items.date_day.dt.dayofweek
heat = items.groupby(["wd", "h"]).order_id.nunique().unstack(fill_value=0) \
            .reindex(index=range(7), columns=range(24), fill_value=0)
mix = items.groupby(["m", "product"]).net.sum().unstack(fill_value=0)
loads = con.sql("""SELECT table_name, SUM(rows_in), SUM(rows_loaded), SUM(rows_rejected)
                   FROM ops.load_log GROUP BY 1 ORDER BY 2 DESC""").fetchall()
unexplained_diff = int(con.sql("SELECT COALESCE(SUM(ABS(unexplained_diff)), 0) FROM dq.reconciliation").fetchone()[0])
missing_keys = int(con.sql("""SELECT COUNT(*) FROM main_dwh.fact_order_items
                              WHERE order_date_key IS NULL OR order_time_key IS NULL OR product_key IS NULL
                                 OR device_key IS NULL OR traffic_key IS NULL""").fetchone()[0])

data = {
    "note": "Toy Store DEPI project. Money in USD. months: [month, net, orders, items, refund, margin, gross]. "
            "byProduct/byChannel/byDevice: [name, net, orders, items, refundedItems, margin, gross]. "
            "quarters: [quarter, channel, sessions, orders, orderRevenue]. heatmap: orders [weekday Mon..Sun][hour 0..23]. "
            "productMix.rows: [month, net per product in productMix.products order]. "
            "pipeline.tables: [table, rowsIn, rowsLoaded, rowsRejected].",
    "totals": totals, "months": months,
    "byProduct": by("product"), "byChannel": by("channel"), "byDevice": by("device"),
    "quarters": quarters, "heatmap": heat.astype(int).values.tolist(),
    "productMix": {"products": list(mix.columns),
                   "rows": [[m] + [round(v) for v in row] for m, row in zip(mix.index, mix.values)]},
    "pipeline": {"tables": [[t, int(a), int(b), int(c)] for t, a, b, c in loads], "rulesCaught": "300/300",
                 "unexplainedDiff": unexplained_diff, "missingKeys": missing_keys, "factRows": len(items)},
}
OUT.write_text(json.dumps(data, separators=(",", ":"), default=int))
print(f"wrote {OUT} ({OUT.stat().st_size:,} bytes): net ${totals['net']:,.2f}, {totals['items']:,} items")
