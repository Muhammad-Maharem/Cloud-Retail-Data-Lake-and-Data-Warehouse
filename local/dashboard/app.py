"""Toy Store dashboard for the local build (Streamlit on top of the DuckDB warehouse).

Run:  streamlit run dashboard/app.py          (or: docker compose up dashboard)
Opens on http://localhost:8501. Reads data/warehouse/toystore.duckdb in read-only mode,
so it can stay open while Airflow loads new data; press R in the browser to refresh.

Two tabs:
  Sales      the four business questions: trend, conversion, channels, products and devices
  Pipeline   proof the data can be trusted: load runs, watermark, reconciliation, rejected rows
"""
import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

DB = os.environ.get("DUCKDB_PATH", str(Path(__file__).resolve().parents[1] / "data" / "warehouse" / "toystore.duckdb"))
BLUE, TEAL, GREY, RED = "#2563eb", "#0d9488", "#94a3b8", "#dc2626"

st.set_page_config(page_title="Toy Store - local warehouse", layout="wide")


@st.cache_data(ttl=60)
def q(sql):
    con = duckdb.connect(DB, read_only=True)
    try:
        return con.sql(sql).df()
    finally:
        con.close()


CHANNEL = """CASE WHEN utm_source IS NULL AND http_referer IS NULL THEN 'Direct'
                  WHEN utm_source IS NULL THEN 'Organic Search'
                  WHEN utm_source = 'socialbook' THEN 'Paid Social'
                  ELSE 'Paid Search' END"""

st.title("Toy Store · local warehouse")
st.caption(f"DuckDB star schema built by dbt, loaded by Airflow (initial + incremental from Kafka) · {DB}")

years = q("SELECT DISTINCT d.year FROM main_dwh.fact_order_items f JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key ORDER BY 1")["year"].tolist()
pick = st.sidebar.multiselect("Year", years, default=years)
if not pick:
    st.warning("Pick at least one year.")
    st.stop()
yr = ",".join(str(int(y)) for y in pick)

sales, pipeline = st.tabs(["Sales", "Pipeline"])

with sales:
    k = q(f"""SELECT COUNT(DISTINCT f.order_id) orders, SUM(f.price_usd) gross, SUM(f.net_revenue_usd) net,
                     SUM(f.refund_amount_usd) refunds, SUM(f.gross_margin_usd) margin
              FROM main_dwh.fact_order_items f JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
              WHERE d.year IN ({yr})""").iloc[0]
    sess = q(f"SELECT COUNT(*) n FROM ods.website_sessions WHERE year(created_at) IN ({yr})")["n"].iloc[0]
    c = st.columns(6)
    c[0].metric("Net revenue", f"${k.net / 1e6:,.2f}M", help=f"${k.net:,.2f}")
    c[1].metric("Gross revenue", f"${k.gross / 1e6:,.2f}M", help=f"${k.gross:,.2f}")
    c[2].metric("Orders", f"{int(k.orders):,}")
    c[3].metric("Avg order value", f"${k.gross / k.orders:,.2f}")
    c[4].metric("Conversion rate", f"{k.orders / sess:.2%}", help="orders / website sessions")
    c[5].metric("Refund rate", f"{k.refunds / k.gross:.2%}", help="refunds / gross revenue")

    left, right = st.columns([3, 2])
    with left:
        m = q(f"""SELECT date_trunc('month', d.date_day) AS month, SUM(f.price_usd) gross, SUM(f.net_revenue_usd) net
                  FROM main_dwh.fact_order_items f JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
                  WHERE d.year IN ({yr}) GROUP BY 1 ORDER BY 1""")
        fig = px.line(m.melt("month", var_name="series", value_name="USD"), x="month", y="USD", color="series",
                      color_discrete_map={"gross": GREY, "net": BLUE}, title="Q1 · Revenue by month")
        fig.update_layout(height=340, margin=dict(t=50, b=10), legend_title_text="")
        st.plotly_chart(fig, use_container_width=True)
    with right:
        cv = q(f"""SELECT strftime(s.created_at, '%Y-Q') || quarter(s.created_at) AS quarter,
                          COUNT(o.order_id) * 1.0 / COUNT(*) AS conversion
                   FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
                   WHERE year(s.created_at) IN ({yr}) GROUP BY 1 ORDER BY 1""")
        fig = px.bar(cv, x="quarter", y="conversion", title="Q2 · Session-to-order conversion by quarter",
                     color_discrete_sequence=[TEAL])
        fig.update_layout(height=340, margin=dict(t=50, b=10), yaxis_tickformat=".1%")
        st.plotly_chart(fig, use_container_width=True)

    left, mid, right = st.columns(3)
    with left:
        ch = q(f"""SELECT {CHANNEL} AS channel, COUNT(*) sessions, COUNT(o.order_id) orders,
                          COALESCE(SUM(o.price_usd), 0) revenue
                   FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
                   WHERE year(s.created_at) IN ({yr}) GROUP BY 1 ORDER BY revenue DESC""")
        ch["revenue_per_session"] = ch.revenue / ch.sessions
        fig = px.bar(ch, x="revenue", y="channel", orientation="h", title="Q3 · Revenue by channel",
                     color_discrete_sequence=[BLUE], hover_data=["sessions", "orders", "revenue_per_session"])
        fig.update_layout(height=320, margin=dict(t=50, b=10), yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)
    with mid:
        p = q(f"""SELECT p.product_name, SUM(f.net_revenue_usd) net
                  FROM main_dwh.fact_order_items f JOIN main_dwh.dim_product p USING (product_key)
                  JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
                  WHERE d.year IN ({yr}) GROUP BY 1 ORDER BY 2 DESC""")
        fig = px.bar(p, x="net", y="product_name", orientation="h", title="Net revenue by product",
                     color_discrete_sequence=[BLUE])
        fig.update_layout(height=320, margin=dict(t=50, b=10), yaxis={"categoryorder": "total ascending"}, yaxis_title="")
        st.plotly_chart(fig, use_container_width=True)
    with right:
        q4 = q(f"""SELECT strftime(s.created_at, '%Y-Q') || quarter(s.created_at) AS quarter,
                          SUM(o.price_usd) / COUNT(*) AS revenue_per_session,
                          SUM(o.price_usd) / NULLIF(COUNT(o.order_id), 0) AS revenue_per_order
                   FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
                   WHERE year(s.created_at) IN ({yr}) GROUP BY 1 ORDER BY 1""")
        fig = px.line(q4, x="quarter", y="revenue_per_session", markers=True,
                      title="Q4 · Revenue per session by quarter", color_discrete_sequence=[TEAL])
        fig.update_layout(height=320, margin=dict(t=50, b=10), yaxis_tickprefix="$")
        st.plotly_chart(fig, use_container_width=True)

    dv = q(f"""SELECT v.device_type, COUNT(DISTINCT f.order_id) orders, SUM(f.net_revenue_usd) net
               FROM main_dwh.fact_order_items f JOIN main_dwh.dim_device v USING (device_key)
               JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
               WHERE d.year IN ({yr}) GROUP BY 1 ORDER BY 3 DESC""")
    st.caption("Orders and net revenue by device: " + " · ".join(
        f"{r.device_type}: {int(r.orders):,} orders, ${r.net:,.0f}" for r in dv.itertuples()))

with pipeline:
    log = q("""SELECT load_type, COUNT(DISTINCT run_id) runs, SUM(rows_in) rows_in, SUM(rows_loaded) loaded,
                      SUM(rows_rejected) rejected, SUM(rows_already_loaded) resent_or_duplicate, SUM(rows_pending) waited
               FROM ops.load_log GROUP BY 1 ORDER BY 1 DESC""")
    rec = q("SELECT SUM(unexplained_diff) d FROM dq.reconciliation")["d"].iloc[0]
    orphans = q("""SELECT COUNT(*) n FROM main_dwh.fact_order_items
                   WHERE order_date_key IS NULL OR order_time_key IS NULL OR product_key IS NULL
                      OR device_key IS NULL OR traffic_key IS NULL""")["n"].iloc[0]
    fact = q("SELECT COUNT(*) n, COUNT(DISTINCT _run_id) runs FROM main_dwh.fact_order_items").iloc[0]
    c = st.columns(4)
    c[0].metric("Fact rows", f"{int(fact.n):,}", help="one row per order item")
    c[1].metric("Load runs feeding the fact", int(fact.runs))
    c[2].metric("Unexplained row differences", int(rec), help="rows in = loaded + rejected + duplicates + waiting")
    c[3].metric("Fact rows with a missing key", int(orphans))

    st.subheader("Loads: initial and incremental")
    st.dataframe(log, use_container_width=True, hide_index=True)
    left, right = st.columns(2)
    with left:
        st.subheader("Watermark per table")
        st.dataframe(q("SELECT table_name, last_created_at, last_run_id FROM ops.watermark ORDER BY 1"),
                     use_container_width=True, hide_index=True)
    with right:
        st.subheader("Rejected rows by rule")
        rj = q("SELECT table_name, rule_code, COUNT(*) n FROM dq.rejected_records GROUP BY 1, 2 ORDER BY 3 DESC")
        if rj.empty:
            st.info("No rejected rows in the loads so far.")
        else:
            st.dataframe(rj, use_container_width=True, hide_index=True)
    st.subheader("Last 10 loads")
    st.dataframe(q("SELECT * FROM ops.load_log ORDER BY logged_at DESC LIMIT 10"), use_container_width=True, hide_index=True)
