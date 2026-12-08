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

Layout:
  sidebar      filters: date range with quick ranges, product, device, channel, item status
  header       light/dark switch, report download, last-load strip, active filters
  KPI cards    eight numbers with a monthly sparkline each
  Overview     trend, channels, products, devices, conversion, revenue per session
  Deep dive    pick a metric, a grain and a split, see the chart and table, export CSV
  Pipeline     proof the data can be trusted: load runs, watermark, reconciliation, rejected rows
"""
import hmac
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

HERE = Path(__file__).resolve().parent
DB = os.environ.get("DUCKDB_PATH", str(HERE.parent / "data" / "warehouse" / "toystore.duckdb"))
SNAPSHOT = HERE / "snapshot"
LIVE = Path(DB).exists()

LINKS = {
    "Presentation": "https://claude.ai/artifact/FhdYEDxrxZZAq198uJRbHg",
    "Documentation": "https://claude.ai/artifact/PhD5yVq6JYATyt6BTR2DnT",
    "GitHub": "https://github.com/Muhammad-Maharem/Cloud-Retail-Data-Lake-and-Data-Warehouse",
}

# Two palettes, same accents. Navy / teal / amber is the project's look.
THEMES = {
    "light": dict(bg="#F6F4EF", card="#FFFFFF", side="#FFFFFF", line="#E4E1D8", text="#14213D",
                  muted="#5B6474", grid="#ECEAE4", strip="#EAF3F1", chip="#FFFFFF", band="#14213D",
                  band_text="#F6F4EF", input="#FFFFFF"),
    "dark": dict(bg="#0D1424", card="#16213A", side="#111A2E", line="#24324F", text="#E8EDF5",
                 muted="#9AA8BD", grid="#22304B", strip="#13253A", chip="#1B2944", band="#16213A",
                 band_text="#F6F4EF", input="#1B2944"),
}
NAVY, TEAL, AMBER, CORAL, SKY, VIOLET = "#14213D", "#1F7A70", "#E9A23B", "#D9594C", "#3F88C5", "#7B61C9"
SERIES = [TEAL, AMBER, SKY, CORAL, VIOLET, "#8A9A5B"]

st.set_page_config(page_title="Toy Store Data Platform", page_icon="🧸", layout="wide")

if "theme" not in st.session_state:
    st.session_state.theme = "light"
T = THEMES[st.session_state.theme]
ACCENT_TEXT = "#7FD1C3" if st.session_state.theme == "dark" else TEAL

st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;700&family=Inter:wght@400;600&display=swap');
html, body, [class*="css"], .stApp {{ font-family: 'Inter', sans-serif; }}
.stApp, [data-testid="stHeader"] {{ background: {T['bg']}; }}
.stApp, .stApp p, .stApp label, .stApp span, .stApp li {{ color: {T['text']}; }}
h1, h2, h3, h4, .brand-title {{ font-family: 'Space Grotesk', sans-serif !important; color: {T['text']} !important; }}
#MainMenu, footer {{ visibility: hidden; }}
[data-testid="stSidebar"] {{ background: {T['side']}; border-right: 1px solid {T['line']}; }}
[data-testid="stSidebar"] .side-h {{ font-family: 'Space Grotesk', sans-serif; font-weight: 700; font-size: 13px;
    letter-spacing: .1em; text-transform: uppercase; color: {T['muted']}; margin: 14px 0 2px 0; }}
[data-baseweb="input"], [data-baseweb="input"] input, [data-baseweb="select"] > div,
[data-baseweb="base-input"], [data-testid="stDateInput"] input {{
    background: {T['input']} !important; color: {T['text']} !important; border-color: {T['line']} !important; }}
[data-testid="stDateInput"] div, [data-testid="stMultiSelect"] div, [data-testid="stSelectbox"] div {{
    background-color: {T['input']} !important; color: {T['text']} !important; }}
[data-testid="stDateInput"] input, [data-testid="stSelectbox"] input {{ color: {T['text']} !important;
    -webkit-text-fill-color: {T['text']} !important; }}
[data-testid="stWidgetLabel"], [data-testid="stWidgetLabel"] * {{ background-color: transparent !important; }}
[data-baseweb="tag"] {{ background: {TEAL} !important; }}
[data-baseweb="tag"] span {{ color: #FFFFFF !important; }}
[data-baseweb="popover"] ul, [data-baseweb="popover"] li {{ background: {T['input']}; color: {T['text']}; }}
div.stButton > button, div.stDownloadButton > button, a[data-testid="stBaseLinkButton-secondary"] {{
    background: {T['card']}; color: {T['text']}; border: 1px solid {T['line']}; border-radius: 10px; font-weight: 600; }}
div.stButton > button:hover, div.stDownloadButton > button:hover {{ border-color: {TEAL}; color: {ACCENT_TEXT}; }}
div.stButton > button p, div.stDownloadButton > button p, a[data-testid="stBaseLinkButton-secondary"] p {{ color: inherit; }}
div[data-testid="stFormSubmitButton"] > button {{ background: {TEAL}; border: none; color: #FFFFFF;
    font-weight: 600; border-radius: 10px; height: 46px; }}
div[data-testid="stFormSubmitButton"] > button p {{ color: #FFFFFF; }}
.stTabs [data-baseweb="tab-list"] {{ gap: 6px; border-bottom: 1px solid {T['line']}; }}
.stTabs [data-baseweb="tab"] {{ font-weight: 600; }}
.stTabs [data-baseweb="tab"] p {{ color: {T['muted']}; }}
.stTabs [aria-selected="true"] p {{ color: {ACCENT_TEXT} !important; }}
.stTabs [data-baseweb="tab-highlight"] {{ background: {AMBER}; }}
[data-testid="stPlotlyChart"] {{ background: {T['card']}; border: 1px solid {T['line']}; border-radius: 14px; padding: 6px; }}
[data-testid="stMetric"] {{ background: {T['card']}; border: 1px solid {T['line']}; border-left: 5px solid {TEAL};
    border-radius: 12px; padding: 14px 16px; }}
[data-testid="stMetricValue"] {{ color: {T['text']}; font-family: 'Space Grotesk', sans-serif; }}

.band {{ background: {T['band']}; border-radius: 16px; padding: 18px 24px; border-bottom: 5px solid {AMBER}; }}
.band .t {{ font-family: 'Space Grotesk', sans-serif; font-size: 30px; font-weight: 700; color: {T['band_text']}; margin: 0; }}
.band .s {{ color: #BFD3D8; font-size: 13px; letter-spacing: .14em; text-transform: uppercase; margin: 6px 0 0 0; }}
.strip {{ background: {T['strip']}; border: 1px solid {T['line']}; border-radius: 12px; padding: 10px 16px;
    display: flex; justify-content: space-between; flex-wrap: wrap; gap: 8px; font-size: 14px; margin: 10px 0 4px 0; }}
.strip .dot {{ display: inline-block; width: 9px; height: 9px; border-radius: 50%; background: #2BB673; margin-right: 8px; }}
.strip b {{ color: {T['text']}; }}
.strip .r {{ color: {ACCENT_TEXT}; font-weight: 600; }}
.chips {{ display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin: 6px 0 12px 0; font-size: 13px; }}
.chips .lbl {{ color: {T['muted']}; font-weight: 600; letter-spacing: .08em; }}
.chip {{ background: {T['chip']}; border: 1px solid {T['line']}; border-radius: 999px; padding: 3px 12px; color: {T['text']}; }}
.kgrid {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 14px; margin-bottom: 16px; }}
@media (max-width: 1100px) {{ .kgrid {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }} }}
.kcard {{ background: {T['card']}; border: 1px solid {T['line']}; border-radius: 14px; padding: 14px 16px 8px 16px;
    border-top: 4px solid var(--c); }}
.kcard .h {{ font-size: 12px; font-weight: 700; letter-spacing: .1em; text-transform: uppercase; color: {T['muted']}; }}
.kcard .v {{ font-family: 'Space Grotesk', sans-serif; font-size: 28px; font-weight: 700; color: {T['text']}; margin: 4px 0 2px 0; }}
.kcard .f {{ display: flex; justify-content: space-between; font-size: 12px; color: {T['muted']}; }}
.kcard .f .up {{ color: #2BB673; font-weight: 600; }}
.kcard .f .down {{ color: {CORAL}; font-weight: 600; }}
.kcard svg {{ display: block; margin-top: 6px; }}

.panel {{ background: {NAVY}; border-radius: 20px; padding: 44px 40px; min-height: 560px; border-left: 10px solid {AMBER}; }}
.panel .kicker {{ color: {AMBER}; font-weight: 600; letter-spacing: .12em; text-transform: uppercase; font-size: 13px; }}
.panel .brand-title {{ color: #F6F4EF !important; font-size: 44px; line-height: 1.05; margin: 14px 0 12px 0; }}
.panel .lead {{ color: #BFD3D8; font-size: 16px; line-height: 1.55; max-width: 480px; }}
.stats {{ display: flex; gap: 14px; margin-top: 30px; flex-wrap: wrap; }}
.stat {{ background: #1C2C4F; border-radius: 12px; padding: 14px 16px; min-width: 130px; }}
.stat b {{ display: block; font-family: 'Space Grotesk', sans-serif; font-size: 24px; color: #7FD1C3; }}
.stat span {{ color: #BFD3D8 !important; font-size: 13px; }}
.team {{ color: #8FA3B8; font-size: 13px; margin-top: 34px; }}
.signin h2 {{ font-size: 32px; margin-bottom: 4px; }}
</style>
""", unsafe_allow_html=True)


# ---------- sign-in ----------
def credentials():
    try:
        auth = st.secrets["auth"]
        return auth["username"], auth["password"]
    except Exception:
        return None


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
        cols = st.columns(len(LINKS))
        for col, (label, url) in zip(cols, LINKS.items()):
            col.link_button(label, url, width="stretch")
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


CHANNEL = """CASE WHEN s.website_session_id IS NULL THEN 'Unknown'
                  WHEN s.utm_source IS NULL AND s.http_referer IS NULL THEN 'Direct'
                  WHEN s.utm_source IS NULL THEN 'Organic Search'
                  WHEN s.utm_source = 'socialbook' THEN 'Paid Social'
                  ELSE 'Paid Search' END"""


@st.cache_data(ttl=60)
def items():
    """One row per order item, already joined to its date, product, device and channel."""
    df = q(f"""SELECT f.order_id, d.date_day, p.product_name AS product, v.device_type AS device,
                      {CHANNEL} AS channel,
                      CAST(f.price_usd AS DOUBLE) AS gross, CAST(f.refund_amount_usd AS DOUBLE) AS refund,
                      CAST(f.net_revenue_usd AS DOUBLE) AS net, CAST(f.gross_margin_usd AS DOUBLE) AS margin
               FROM main_dwh.fact_order_items f
               JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
               JOIN main_dwh.dim_product p USING (product_key)
               JOIN main_dwh.dim_device v USING (device_key)
               LEFT JOIN ods.orders o USING (order_id)
               LEFT JOIN ods.website_sessions s ON o.website_session_id = s.website_session_id""")
    df["date_day"] = pd.to_datetime(df["date_day"]).dt.date
    df["status"] = df["refund"].gt(0).map({True: "Refunded", False: "Kept"})
    return df


@st.cache_data(ttl=60)
def sessions_daily():
    """Sessions, orders and order revenue per day and channel (for conversion and revenue per session)."""
    df = q(f"""SELECT CAST(s.created_at AS DATE) AS day, {CHANNEL} AS channel, COUNT(*) AS sessions,
                      COUNT(o.order_id) AS orders, COALESCE(SUM(o.price_usd), 0) AS revenue
               FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
               GROUP BY 1, 2""")
    df["day"] = pd.to_datetime(df["day"]).dt.date
    return df


data = items()
FIRST, LAST = min(data.date_day), max(data.date_day)
PRODUCTS = sorted(data["product"].unique())
DEVICES = sorted(data["device"].unique())
CHANNELS = sorted(data["channel"].unique())
STATUSES = ["Kept", "Refunded"]


# ---------- filters (sidebar) ----------
def reset_filters():
    st.session_state.update(date_from=FIRST, date_to=LAST, f_product=PRODUCTS, f_device=DEVICES,
                            f_channel=CHANNELS, f_status=STATUSES, quick="All")


def quick_range(name):
    start = {
        "30D": LAST - timedelta(days=29),
        "90D": LAST - timedelta(days=89),
        "QTD": date(LAST.year, 3 * ((LAST.month - 1) // 3) + 1, 1),
        "YTD": date(LAST.year, 1, 1),
        "12M": LAST - timedelta(days=364),
        "All": FIRST,
    }[name]
    st.session_state.update(date_from=max(start, FIRST), date_to=LAST, quick=name)


if "date_from" not in st.session_state:
    reset_filters()

with st.sidebar:
    st.markdown("### 🧸 Filters")
    st.button("↺  Reset all filters", on_click=reset_filters, width="stretch")
    st.markdown('<div class="side-h">Date range</div>', unsafe_allow_html=True)
    st.date_input("From", key="date_from", min_value=FIRST, max_value=LAST)
    st.date_input("To", key="date_to", min_value=FIRST, max_value=LAST)
    st.caption(f"Data covers {FIRST:%d %b %Y} to {LAST:%d %b %Y}. Quick ranges count back from the last day.")
    st.markdown('<div class="side-h">Product</div>', unsafe_allow_html=True)
    st.multiselect("Product", PRODUCTS, key="f_product", label_visibility="collapsed")
    st.markdown('<div class="side-h">Device</div>', unsafe_allow_html=True)
    st.multiselect("Device", DEVICES, key="f_device", label_visibility="collapsed")
    st.markdown('<div class="side-h">Traffic channel</div>', unsafe_allow_html=True)
    st.multiselect("Channel", CHANNELS, key="f_channel", label_visibility="collapsed")
    st.markdown('<div class="side-h">Item status</div>', unsafe_allow_html=True)
    st.multiselect("Status", STATUSES, key="f_status", label_visibility="collapsed")
    st.caption("An empty box means all values.")

d_from, d_to = st.session_state.date_from, st.session_state.date_to
if d_from > d_to:
    d_from, d_to = d_to, d_from
pick = {k: (st.session_state[k] or opts) for k, opts in
        [("f_product", PRODUCTS), ("f_device", DEVICES), ("f_channel", CHANNELS), ("f_status", STATUSES)]}

f = data[(data.date_day >= d_from) & (data.date_day <= d_to)
         & data["product"].isin(pick["f_product"]) & data["device"].isin(pick["f_device"])
         & data["channel"].isin(pick["f_channel"]) & data["status"].isin(pick["f_status"])]
s = sessions_daily()
s = s[(s.day >= d_from) & (s.day <= d_to) & s["channel"].isin(pick["f_channel"])]


# ---------- numbers ----------
def kpis(df):
    orders = df["order_id"].nunique()
    gross, refund, net, margin = df.gross.sum(), df.refund.sum(), df.net.sum(), df.margin.sum()
    return dict(net=net, orders=orders, items=len(df), aov=(gross / orders if orders else 0),
                refund_rate=(df.status.eq("Refunded").mean() if len(df) else 0), refund=refund,
                margin=margin, margin_pct=(margin / gross if gross else 0), gross=gross)


def monthly(df):
    m = df.assign(month=pd.to_datetime(df.date_day).dt.to_period("M").dt.to_timestamp())
    g = m.groupby("month").agg(net=("net", "sum"), gross=("gross", "sum"), refund=("refund", "sum"),
                               margin=("margin", "sum"), items=("net", "size"),
                               orders=("order_id", "nunique"),
                               refunded=("status", lambda x: (x == "Refunded").sum())).reset_index()
    g["aov"] = g.gross / g.orders.where(g.orders > 0)
    g["refund_rate"] = g.refunded / g["items"]
    g["margin_pct"] = g.margin / g.gross.where(g.gross > 0)
    return g.fillna(0)


def money(v):
    a = abs(v)
    if a >= 1e6:
        return f"${v / 1e6:,.2f}M"
    if a >= 1e3:
        return f"${v / 1e3:,.1f}K"
    return f"${v:,.2f}"


def spark(values, color, w=240, h=42):
    vals = [float(v) for v in values]
    if len(vals) < 2:
        return f'<svg width="100%" height="{h}" viewBox="0 0 {w} {h}"></svg>'
    lo, hi = min(vals), max(vals)
    span = (hi - lo) or 1
    pts = [(i * w / (len(vals) - 1), h - 4 - (v - lo) / span * (h - 8)) for i, v in enumerate(vals)]
    line = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
    area = f"0,{h} " + line + f" {w},{h}"
    return (f'<svg width="100%" height="{h}" viewBox="0 0 {w} {h}" preserveAspectRatio="none">'
            f'<polygon points="{area}" fill="{color}" fill-opacity="0.12"/>'
            f'<polyline points="{line}" fill="none" stroke="{color}" stroke-width="2.2" '
            f'stroke-linejoin="round" stroke-linecap="round"/></svg>')


def trend(series):
    """Last full month against the one before it."""
    if len(series) < 3:
        return ""
    prev, last = float(series.iloc[-3]), float(series.iloc[-2])
    if not prev:
        return ""
    ch = (last - prev) / abs(prev)
    return f'<span class="{"up" if ch >= 0 else "down"}">{"▲" if ch >= 0 else "▼"} {abs(ch):.0%} m/m</span>'


K = kpis(f)
M = monthly(f) if len(f) else pd.DataFrame(columns=["month", "net", "orders", "items", "aov", "refund_rate",
                                                     "refund", "margin", "margin_pct", "gross"])


# ---------- header ----------
def toggle_theme():
    st.session_state.theme = "dark" if st.session_state.theme == "light" else "light"


def report_html():
    by = lambda col: (f.groupby(col).agg(items=("net", "size"), orders=("order_id", "nunique"),
                                          net_revenue=("net", "sum"), refunds=("refund", "sum"))
                      .sort_values("net_revenue", ascending=False).round(2).reset_index())
    mm = M[["month", "orders", "items", "net", "refund", "margin"]].copy()
    mm["month"] = pd.to_datetime(mm["month"]).dt.strftime("%Y-%m")
    rows = "".join(f"<tr><td>{a}</td><td>{b}</td></tr>" for a, b in [
        ("Net revenue", money(K["net"])), ("Orders", f"{K['orders']:,}"), ("Items sold", f"{K['items']:,}"),
        ("Average order value", f"${K['aov']:,.2f}"), ("Refund rate", f"{K['refund_rate']:.1%}"),
        ("Refund amount", money(K["refund"])), ("Gross margin", money(K["margin"])),
        ("Margin %", f"{K['margin_pct']:.1%}")])
    filt = (f"{d_from} to {d_to} · products: {', '.join(pick['f_product'])} · devices: "
            f"{', '.join(pick['f_device'])} · channels: {', '.join(pick['f_channel'])} · status: "
            f"{', '.join(pick['f_status'])}")
    tbl = lambda df: df.to_html(index=False, border=0, float_format=lambda v: f"{v:,.2f}")
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Toy Store report</title>
<style>body{{font-family:Inter,Arial,sans-serif;color:#14213D;max-width:960px;margin:32px auto;padding:0 20px}}
h1{{border-bottom:5px solid #E9A23B;padding-bottom:8px}} h2{{color:#1F7A70;margin-top:32px}}
table{{border-collapse:collapse;width:100%;font-size:14px}} th,td{{text-align:left;padding:6px 10px;border-bottom:1px solid #E4E1D8}}
th{{background:#14213D;color:#fff}} .f{{color:#5B6474;font-size:13px}}</style></head><body>
<h1>Toy Store Data Platform · sales report</h1>
<p class="f">Generated {datetime.now():%Y-%m-%d %H:%M} · data: {source} · filters: {filt}</p>
<h2>Key numbers</h2><table>{rows}</table>
<h2>By product</h2>{tbl(by('product'))}
<h2>By traffic channel</h2>{tbl(by('channel'))}
<h2>By device</h2>{tbl(by('device'))}
<h2>By month</h2>{tbl(mm)}
<p class="f">DEPI Data Engineering track · Seif · Mohamed · Nourhan · Kerlos · Mohamed · Adel</p></body></html>"""


if LIVE:
    source = "live DuckDB warehouse"
else:
    snap = SNAPSHOT / "snapshot.json"
    source = f"snapshot taken {json.loads(snap.read_text()).get('taken_at', '')}" if snap.exists() else "snapshot"

head_l, head_r = st.columns([1.6, 1])
with head_l:
    st.markdown("""<div class="band"><p class="t">🧸 Toy Store Data Platform</p>
    <p class="s">Sales dashboard · star schema built by dbt on DuckDB</p></div>""", unsafe_allow_html=True)
with head_r:
    b = st.columns([1, 1.3, 1] if creds else [1, 1.3])
    b[0].button("🌙  Dark" if st.session_state.theme == "light" else "☀️  Light", on_click=toggle_theme,
                width="stretch")
    b[1].download_button("⬇  Download report", report_html(), file_name=f"toystore_report_{d_from}_{d_to}.html",
                         mime="text/html", width="stretch")
    if creds and b[2].button("Sign out", width="stretch"):
        st.session_state["signed_in"] = False
        st.rerun()
    lk = st.columns(len(LINKS))
    for col, (label, url) in zip(lk, LINKS.items()):
        col.link_button(label, url, width="stretch")

# last load strip
last = q("""SELECT run_id, load_type, MAX(logged_at) logged_at, SUM(rows_loaded) rows_loaded,
                   MAX(watermark_after) watermark
            FROM ops.load_log GROUP BY 1, 2 ORDER BY logged_at DESC LIMIT 1""")
runs = int(q("SELECT COUNT(DISTINCT run_id) n FROM ops.load_log")["n"].iloc[0])
if len(last):
    r = last.iloc[0]
    ago = datetime.now() - pd.Timestamp(r.logged_at).to_pydatetime()
    ago_txt = (f"{int(ago.total_seconds() // 60)} min ago" if ago < timedelta(hours=1)
               else f"{int(ago.total_seconds() // 3600)} h ago" if ago < timedelta(days=2)
               else f"{ago.days} days ago")
    st.markdown(f"""<div class="strip"><span><span class="dot"></span><b>{'Live warehouse' if LIVE else 'Snapshot'}</b>
    · last load <b>{r.load_type}</b> · {int(r.rows_loaded):,} rows · {pd.Timestamp(r.logged_at):%d %b %Y %H:%M}
    ({ago_txt}) · {runs} run(s) so far · watermark {pd.Timestamp(r.watermark):%d %b %Y}</span>
    <span class="r">Loaded by Airflow from Kafka · checked by dq.reconciliation</span></div>""",
                unsafe_allow_html=True)

# quick ranges + active chips
qr = st.columns([1, 1, 1, 1, 1, 1, 4])
for col, name in zip(qr, ["30D", "90D", "QTD", "YTD", "12M", "All"]):
    label = f"● {name}" if st.session_state.get("quick") == name else name
    col.button(label, key=f"q_{name}", on_click=quick_range, args=(name,), width="stretch")
with qr[-1]:
    def chip(sel, opts, icon):
        return f'<span class="chip">{icon} {"All" if set(sel) == set(opts) else ", ".join(sel)}</span>'
    st.markdown(f"""<div class="chips"><span class="lbl">ACTIVE</span>
    <span class="chip">📅 {d_from:%d %b %Y} → {d_to:%d %b %Y}</span>
    {chip(pick['f_product'], PRODUCTS, '🧸')}{chip(pick['f_device'], DEVICES, '💻')}
    {chip(pick['f_channel'], CHANNELS, '📣')}{chip(pick['f_status'], STATUSES, '↩')}</div>""",
                unsafe_allow_html=True)

if f.empty:
    st.warning("No order items match these filters. Widen the date range or press Reset all filters.")
    st.stop()

# KPI cards
cards = [
    ("Net revenue", money(K["net"]), "after refunds", "net", TEAL),
    ("Orders", f"{K['orders']:,}", f"{K['items'] / K['orders']:.2f} items / order", "orders", SKY),
    ("Items sold", f"{K['items']:,}", "order lines", "items", VIOLET),
    ("Average order value", f"${K['aov']:,.2f}", "gross / orders", "aov", AMBER),
    ("Gross margin", money(K["margin"]), "price minus cost", "margin", TEAL),
    ("Margin %", f"{K['margin_pct']:.1%}", "of gross revenue", "margin_pct", SKY),
    ("Refund rate", f"{K['refund_rate']:.1%}", "items refunded", "refund_rate", CORAL),
    ("Refund amount", money(K["refund"]), "money returned", "refund", AMBER),
]
html = "".join(f"""<div class="kcard" style="--c:{c}"><div class="h">{h}</div><div class="v">{v}</div>
<div class="f"><span>{sub}</span>{trend(M[col]) if len(M) else ''}</div>{spark(M[col].tolist() if len(M) else [], c)}</div>"""
               for h, v, sub, col, c in cards)
st.markdown(f'<div class="kgrid">{html}</div>', unsafe_allow_html=True)


# ---------- charts ----------
def style(fig, height=340, title=None):
    fig.update_layout(height=height, margin=dict(t=56 if title else 20, b=30, l=10, r=10),
                      paper_bgcolor=T["card"], plot_bgcolor=T["card"], title=dict(text=title, x=0.01, xanchor="left"),
                      font=dict(family="Inter, Arial, sans-serif", color=T["muted"]),
                      title_font=dict(family="Space Grotesk, Arial, sans-serif", size=17, color=T["text"]),
                      legend=dict(orientation="h", y=1.08, x=1, xanchor="right", title_text=""),
                      hoverlabel=dict(bgcolor=T["card"], font_color=T["text"]))
    fig.update_xaxes(showgrid=False, linecolor=T["line"])
    fig.update_yaxes(gridcolor=T["grid"], zerolinecolor=T["grid"], automargin=True)
    fig.update_xaxes(automargin=True)
    return fig


overview, deep, pipeline = st.tabs(["Overview", "Deep dive", "Pipeline health"])

with overview:
    fig = go.Figure()
    fig.add_bar(x=M.month, y=M.net, name="Net revenue ($)", marker_color=TEAL, opacity=0.85)
    fig.add_scatter(x=M.month, y=M.orders, name="Orders", yaxis="y2", mode="lines+markers",
                    line=dict(color=AMBER, width=3))
    fig.update_layout(yaxis=dict(title="Net revenue", tickprefix="$"),
                      yaxis2=dict(title="Orders", overlaying="y", side="right", showgrid=False, rangemode="tozero"))
    st.plotly_chart(style(fig, 380, "Monthly net revenue and orders"), width="stretch", theme=None)

    a, b2 = st.columns([1.4, 1])
    with a:
        ch = f.groupby("channel").agg(net=("net", "sum"), orders=("order_id", "nunique")).reset_index()
        sc = s.groupby("channel").agg(sessions=("sessions", "sum")).reset_index()
        ch = ch.merge(sc, on="channel", how="left")
        ch["revenue_per_session"] = ch.net / ch.sessions
        fig = px.bar(ch.sort_values("net"), x="net", y="channel", orientation="h", text_auto="$.3s",
                     color_discrete_sequence=[NAVY if st.session_state.theme == "light" else SKY],
                     hover_data={"orders": ":,", "sessions": ":,", "revenue_per_session": ":$.2f"})
        fig.update_layout(yaxis_title="", xaxis_title="Net revenue")
        st.plotly_chart(style(fig, 330, "Revenue by traffic channel"), width="stretch", theme=None)
    with b2:
        st_ = f.groupby("status").size().reset_index(name="items")
        fig = px.pie(st_, names="status", values="items", hole=0.62, color="status",
                     color_discrete_map={"Kept": TEAL, "Refunded": CORAL})
        fig.update_traces(textinfo="percent", textfont_color="#FFFFFF")
        st.plotly_chart(style(fig, 330, "Items kept vs refunded"), width="stretch", theme=None)

    a, b2 = st.columns(2)
    with a:
        p = f.groupby("product").agg(net=("net", "sum"), refund=("refund", "sum")).reset_index()
        fig = px.bar(p.sort_values("net"), x="net", y="product", orientation="h", text_auto="$.3s",
                     color_discrete_sequence=[TEAL])
        fig.update_layout(yaxis_title="", xaxis_title="Net revenue")
        st.plotly_chart(style(fig, 330, "Net revenue by product"), width="stretch", theme=None)
    with b2:
        dv = f.groupby("device").agg(orders=("order_id", "nunique")).reset_index()
        fig = px.pie(dv, names="device", values="orders", hole=0.62, color_discrete_sequence=[SKY, AMBER, VIOLET])
        fig.update_traces(textinfo="percent+label", textfont_color="#FFFFFF")
        st.plotly_chart(style(fig, 330, "Orders by device"), width="stretch", theme=None)

    sq = s.assign(quarter=pd.to_datetime(s.day).dt.to_period("Q").astype(str)).groupby("quarter") \
          .agg(sessions=("sessions", "sum"), orders=("orders", "sum"), revenue=("revenue", "sum")).reset_index()
    sq["conversion"] = sq.orders / sq.sessions
    sq["revenue_per_session"] = sq.revenue / sq.sessions
    a, b2 = st.columns(2)
    with a:
        fig = px.bar(sq, x="quarter", y="conversion", color_discrete_sequence=[SKY])
        fig.update_layout(yaxis_tickformat=".1%", xaxis_title="", yaxis_title="Orders / sessions")
        st.plotly_chart(style(fig, 320, "Session-to-order conversion by quarter"), width="stretch", theme=None)
    with b2:
        fig = px.line(sq, x="quarter", y="revenue_per_session", markers=True, color_discrete_sequence=[AMBER])
        fig.update_layout(yaxis_tickprefix="$", xaxis_title="", yaxis_title="Revenue / session")
        st.plotly_chart(style(fig, 320, "Revenue per session by quarter"), width="stretch", theme=None)
    st.caption("Conversion and revenue per session use all website sessions in the date range and channels "
               "picked; product, device and status filters don't apply to them, since a session has no product.")

with deep:
    ctl, chart = st.columns([1, 3])
    with ctl:
        st.markdown("#### Slice controls")
        metric = st.radio("Metric", ["Net revenue", "Orders", "Items sold", "Refund amount", "Gross margin"])
        grain = st.radio("Grain", ["Day", "Week", "Month"], index=1, horizontal=True)
        split = st.selectbox("Split by", ["Nothing", "Product", "Device", "Channel", "Status"])
    agg = {"Net revenue": ("net", "sum"), "Orders": ("order_id", "nunique"), "Items sold": ("net", "size"),
           "Refund amount": ("refund", "sum"), "Gross margin": ("margin", "sum")}[metric]
    freq = {"Day": "D", "Week": "W-MON", "Month": "M"}[grain]
    dd = f.assign(period=pd.to_datetime(f.date_day).dt.to_period(freq).dt.start_time)
    keys = ["period"] + ([split.lower()] if split != "Nothing" else [])
    sl = dd.groupby(keys).agg(value=agg).reset_index().rename(columns={"value": metric})
    with chart:
        if split == "Nothing":
            fig = px.area(sl, x="period", y=metric, color_discrete_sequence=[TEAL])
        else:
            fig = px.line(sl, x="period", y=metric, color=split.lower(), color_discrete_sequence=SERIES)
        if metric in ("Net revenue", "Refund amount", "Gross margin"):
            fig.update_layout(yaxis_tickprefix="$")
        fig.update_layout(xaxis_title="", yaxis_title=metric)
        st.plotly_chart(style(fig, 400, f"{metric} by {grain.lower()}"
                                         + ("" if split == "Nothing" else f", split by {split.lower()}")),
                        width="stretch", theme=None)
    with ctl:
        st.download_button("⬇  Export slice (CSV)", sl.to_csv(index=False),
                           file_name=f"slice_{metric.lower().replace(' ', '_')}_{grain.lower()}.csv",
                           mime="text/csv", width="stretch")
        st.download_button("⬇  Export filtered rows (CSV)", f.to_csv(index=False),
                           file_name="order_items_filtered.csv", mime="text/csv", width="stretch")
    st.markdown("#### Slice table")
    show = sl.copy()
    show["period"] = pd.to_datetime(show["period"]).dt.date
    st.dataframe(show.sort_values("period", ascending=False), width="stretch", hide_index=True, height=320)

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
