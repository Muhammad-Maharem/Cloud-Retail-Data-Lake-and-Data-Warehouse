"""Toy Store dashboard for the local build (Streamlit on top of the DuckDB warehouse).

Run:  streamlit run dashboard/app.py          (or: docker compose up dashboard)
Opens on http://localhost:8501.

Where the data comes from:
  - data/warehouse/toystore.duckdb when it exists (the local stack, read-only, so it can stay
    open while Airflow loads new data; press R in the browser to refresh)
  - otherwise dashboard/snapshot/*.parquet, a small copy written by
    scripts/export_dashboard_snapshot.py. This is what the online version reads.

Sign-in: set [auth] username and password in .streamlit/secrets.toml (or in the app's
Secrets on Streamlit Community Cloud). With no secrets set, the dashboard opens directly.

Two tabs:
  Sales      the four business questions: trend, conversion, channels, products and devices
  Pipeline   proof the data can be trusted: load runs, watermark, reconciliation, rejected rows
"""
import hmac
import json
import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

HERE = Path(__file__).resolve().parent
DB = os.environ.get("DUCKDB_PATH", str(HERE.parent / "data" / "warehouse" / "toystore.duckdb"))
SNAPSHOT = HERE / "snapshot"
LIVE = Path(DB).exists()

NAVY, TEAL, AMBER, GREY, PAPER = "#14213D", "#1F7A70", "#E9A23B", "#A3ACB9", "#F6F4EF"
LINKS = {
    "Presentation": "https://claude.ai/artifact/FhdYEDxrxZZAq198uJRbHg",
    "Documentation": "https://claude.ai/artifact/PhD5yVq6JYATyt6BTR2DnT",
    "GitHub": "https://github.com/Muhammad-Maharem/Cloud-Retail-Data-Lake-and-Data-Warehouse",
}

st.set_page_config(page_title="Toy Store Data Platform", page_icon="🧸", layout="wide")

st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;700&family=Inter:wght@400;600&display=swap');
html, body, [class*="css"], .stApp {{ font-family: 'Inter', sans-serif; }}
.stApp {{ background: {PAPER}; }}
h1, h2, h3, .brand-title {{ font-family: 'Space Grotesk', sans-serif !important; color: {NAVY}; }}
#MainMenu, footer {{ visibility: hidden; }}
[data-testid="stMetric"] {{ background: #FFFFFF; border: 1px solid #E4E1D8; border-left: 5px solid {TEAL};
    border-radius: 12px; padding: 14px 16px; }}
[data-testid="stMetricLabel"] p {{ color: #5B6474; font-weight: 600; }}
[data-testid="stMetricValue"] {{ color: {NAVY}; font-family: 'Space Grotesk', sans-serif; }}
.stTabs [data-baseweb="tab"] {{ font-weight: 600; }}
.stTabs [aria-selected="true"] {{ color: {TEAL} !important; }}
.topbar {{ background: {NAVY}; border-radius: 14px; padding: 18px 24px; margin-bottom: 8px;
    border-bottom: 5px solid {AMBER}; }}
.topbar .t {{ font-family: 'Space Grotesk', sans-serif; font-size: 28px; font-weight: 700; color: #F6F4EF; margin: 0; }}
.topbar .s {{ color: #BFD3D8; font-size: 15px; margin: 4px 0 0 0; }}
.panel {{ background: {NAVY}; border-radius: 20px; padding: 44px 40px; min-height: 560px; position: relative;
    border-left: 10px solid {AMBER}; }}
.panel .kicker {{ color: {AMBER}; font-weight: 600; letter-spacing: .12em; text-transform: uppercase; font-size: 13px; }}
.panel .brand-title {{ color: #F6F4EF !important; font-size: 44px; line-height: 1.05; margin: 14px 0 12px 0; }}
.panel .lead {{ color: #BFD3D8; font-size: 16px; line-height: 1.55; max-width: 480px; }}
.stats {{ display: flex; gap: 14px; margin-top: 30px; flex-wrap: wrap; }}
.stat {{ background: #1C2C4F; border-radius: 12px; padding: 14px 16px; min-width: 130px; }}
.stat b {{ display: block; font-family: 'Space Grotesk', sans-serif; font-size: 24px; color: #7FD1C3; }}
.stat span {{ color: #BFD3D8; font-size: 13px; }}
.team {{ color: #8FA3B8; font-size: 13px; margin-top: 34px; }}
.signin h2 {{ font-size: 32px; margin-bottom: 4px; }}
.signin p {{ color: #5B6474; }}
div.stButton > button[kind="primary"], div[data-testid="stFormSubmitButton"] > button {{
    background: {TEAL}; border: none; color: #FFFFFF; font-weight: 600; border-radius: 10px; height: 46px; }}
div[data-testid="stFormSubmitButton"] > button:hover {{ background: #17625A; color: #FFFFFF; }}
</style>
""", unsafe_allow_html=True)


# ---------- sign-in ----------
def credentials():
    try:
        auth = st.secrets["auth"]
        return auth["username"], auth["password"]
    except Exception:
        return None


def links_row():
    cols = st.columns(len(LINKS))
    for col, (label, url) in zip(cols, LINKS.items()):
        col.link_button(label, url, width="stretch")


creds = credentials()
if creds and not st.session_state.get("signed_in"):
    left, gap, right = st.columns([1.15, 0.08, 1])
    with left:
        st.markdown("""
        <div class="panel">
          <div class="kicker">DEPI · Data Engineering track</div>
          <div class="brand-title">Toy Store<br>Data Platform</div>
          <div class="lead">One online toy store, three years of sessions, orders and refunds,
          built into a star schema twice: on Microsoft Fabric in the cloud and on Airflow, Kafka,
          dbt and DuckDB locally. Both give the same numbers.</div>
          <div class="stats">
            <div class="stat"><b>40,025</b><span>order items</span></div>
            <div class="stat"><b>$1.85M</b><span>net revenue</span></div>
            <div class="stat"><b>300 / 300</b><span>bad rows caught</span></div>
          </div>
          <div class="team">Seif · Mohamed · Nourhan · Kerlos · Mohamed · Adel</div>
        </div>""", unsafe_allow_html=True)
    with right:
        st.markdown("<div style='height:70px'></div>", unsafe_allow_html=True)
        st.markdown('<div class="signin"><h2>Sign in</h2><p>Use the account the team gave you.</p></div>',
                    unsafe_allow_html=True)
        with st.form("signin", clear_on_submit=False):
            user = st.text_input("Username")
            pwd = st.text_input("Password", type="password")
            ok = st.form_submit_button("Open the dashboard", width="stretch")
        if ok:
            if hmac.compare_digest(user, creds[0]) and hmac.compare_digest(pwd, creds[1]):
                st.session_state["signed_in"] = True
                st.rerun()
            else:
                st.error("Wrong username or password.")
        st.markdown("<div style='height:18px'></div>", unsafe_allow_html=True)
        st.caption("About the project")
        links_row()
    st.stop()


# ---------- data ----------
@st.cache_resource
def connection():
    if LIVE:
        return None
    con = duckdb.connect()
    for f in SNAPSHOT.glob("*.parquet"):
        schema, table = f.stem.split(".", 1)
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        con.execute(f"CREATE VIEW {schema}.{table} AS SELECT * FROM read_parquet('{f.as_posix()}')")
    return con


@st.cache_data(ttl=60)
def q(sql):
    if LIVE:
        con = duckdb.connect(DB, read_only=True)
        try:
            return con.sql(sql).df()
        finally:
            con.close()
    return connection().sql(sql).df()


def style(fig, height=330):
    fig.update_layout(height=height, margin=dict(t=56, b=10, l=10, r=10), paper_bgcolor="#FFFFFF",
                      plot_bgcolor="#FFFFFF", font=dict(family="Inter, Arial, sans-serif", color="#334155"),
                      title_font=dict(family="Space Grotesk, Arial, sans-serif", size=17, color=NAVY), legend_title_text="")
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="#ECEAE4")
    return fig


CHANNEL = """CASE WHEN utm_source IS NULL AND http_referer IS NULL THEN 'Direct'
                  WHEN utm_source IS NULL THEN 'Organic Search'
                  WHEN utm_source = 'socialbook' THEN 'Paid Social'
                  ELSE 'Paid Search' END"""

if LIVE:
    source = "live DuckDB warehouse, built by dbt and loaded by Airflow"
else:
    taken = json.loads((SNAPSHOT / "snapshot.json").read_text()).get("taken_at", "") if (SNAPSHOT / "snapshot.json").exists() else ""
    source = f"snapshot of the local warehouse ({taken})"

st.markdown(f"""<div class="topbar"><p class="t">Toy Store Data Platform</p>
<p class="s">Star schema built by dbt on DuckDB · initial + incremental loads from Kafka · data: {source}</p></div>""",
            unsafe_allow_html=True)

top_left, top_right = st.columns([1.3, 1])
with top_left:
    years = q("SELECT DISTINCT d.year FROM main_dwh.fact_order_items f JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key ORDER BY 1")["year"].tolist()
    pick = st.multiselect("Years", years, default=years)
with top_right:
    st.markdown("<div style='height:28px'></div>", unsafe_allow_html=True)
    cols = st.columns(len(LINKS) + (1 if creds else 0))
    for col, (label, url) in zip(cols, LINKS.items()):
        col.link_button(label, url, width="stretch")
    if creds and cols[-1].button("Sign out", width="stretch"):
        st.session_state["signed_in"] = False
        st.rerun()
if not pick:
    st.warning("Pick at least one year.")
    st.stop()
yr = ",".join(str(int(y)) for y in pick)

sales, pipeline = st.tabs(["Sales", "Pipeline health"])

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
                      color_discrete_map={"gross": GREY, "net": TEAL}, title="Q1 · Revenue by month (gross vs net)")
        st.plotly_chart(style(fig, 340), width="stretch")
    with right:
        cv = q(f"""SELECT strftime(s.created_at, '%Y-Q') || quarter(s.created_at) AS quarter,
                          COUNT(o.order_id) * 1.0 / COUNT(*) AS conversion
                   FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
                   WHERE year(s.created_at) IN ({yr}) GROUP BY 1 ORDER BY 1""")
        fig = px.bar(cv, x="quarter", y="conversion", title="Q2 · Session-to-order conversion",
                     color_discrete_sequence=[NAVY])
        fig = style(fig, 340)
        fig.update_layout(yaxis_tickformat=".1%")
        st.plotly_chart(fig, width="stretch")

    left, mid, right = st.columns(3)
    with left:
        ch = q(f"""SELECT {CHANNEL} AS channel, COUNT(*) sessions, COUNT(o.order_id) orders,
                          COALESCE(SUM(o.price_usd), 0) revenue
                   FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
                   WHERE year(s.created_at) IN ({yr}) GROUP BY 1 ORDER BY revenue DESC""")
        ch["revenue_per_session"] = ch.revenue / ch.sessions
        fig = px.bar(ch, x="revenue", y="channel", orientation="h", title="Q3 · Revenue by channel",
                     color_discrete_sequence=[TEAL], hover_data=["sessions", "orders", "revenue_per_session"])
        fig = style(fig, 320)
        fig.update_layout(yaxis={"categoryorder": "total ascending"}, yaxis_title="")
        st.plotly_chart(fig, width="stretch")
    with mid:
        p = q(f"""SELECT p.product_name, SUM(f.net_revenue_usd) net
                  FROM main_dwh.fact_order_items f JOIN main_dwh.dim_product p USING (product_key)
                  JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
                  WHERE d.year IN ({yr}) GROUP BY 1 ORDER BY 2 DESC""")
        fig = px.bar(p, x="net", y="product_name", orientation="h", title="Net revenue by product",
                     color_discrete_sequence=[NAVY])
        fig = style(fig, 320)
        fig.update_layout(yaxis={"categoryorder": "total ascending"}, yaxis_title="")
        st.plotly_chart(fig, width="stretch")
    with right:
        q4 = q(f"""SELECT strftime(s.created_at, '%Y-Q') || quarter(s.created_at) AS quarter,
                          SUM(o.price_usd) / COUNT(*) AS revenue_per_session
                   FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
                   WHERE year(s.created_at) IN ({yr}) GROUP BY 1 ORDER BY 1""")
        fig = px.line(q4, x="quarter", y="revenue_per_session", markers=True,
                      title="Q4 · Revenue per session", color_discrete_sequence=[AMBER])
        fig = style(fig, 320)
        fig.update_layout(yaxis_tickprefix="$")
        st.plotly_chart(fig, width="stretch")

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
    rec = q("SELECT COALESCE(SUM(unexplained_diff), 0) d FROM dq.reconciliation")["d"].iloc[0]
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
    st.dataframe(log, width="stretch", hide_index=True)
    left, right = st.columns(2)
    with left:
        st.subheader("Watermark per table")
        st.dataframe(q("SELECT table_name, last_created_at, last_run_id FROM ops.watermark ORDER BY 1"),
                     width="stretch", hide_index=True)
    with right:
        st.subheader("Rejected rows by rule")
        rj = q("SELECT table_name, rule_code, COUNT(*) n FROM dq.rejected_records GROUP BY 1, 2 ORDER BY 3 DESC")
        if rj.empty:
            st.info("No rejected rows in the loads so far.")
        else:
            st.dataframe(rj, width="stretch", hide_index=True)
    st.subheader("Last 10 loads")
    st.dataframe(q("SELECT * FROM ops.load_log ORDER BY logged_at DESC LIMIT 10"), width="stretch", hide_index=True)
