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

Pages (tabs):
  Overview        KPI cards with sparklines, insights, trend with moving average and forecast, target tracker
  Products        product table, share over time, refunds, products bought together
  Channels        session-to-order funnel, sources, conversion over time, channel x device
  Time patterns   weekday x hour heatmap, daily calendar, hour and weekday profiles
  Compare         two years side by side
  Explorer        search order items, open one order, export
  Pipeline        load runs, watermark, where every incoming row went, rejected rows
"""
import hmac
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import streamlit.components.v1 as components

import ask
import insights
from modeling import build_html

HERE = Path(__file__).resolve().parent
DB = os.environ.get("DUCKDB_PATH", str(HERE.parent / "data" / "warehouse" / "toystore.duckdb"))
SNAPSHOT = HERE / "snapshot"
HAS_DB = Path(DB).exists()


def warehouse_free(tries=4, wait=1.0):
    """The warehouse can be read unless Airflow is writing to it right now (DuckDB lets one
    process write, and nobody read, while that happens). Try a few times before giving up."""
    for _ in range(tries):
        try:
            duckdb.connect(DB, read_only=True).close()
            return True
        except duckdb.IOException:
            time.sleep(wait)
    return False


# LIVE: read the warehouse. BUSY: it exists but a load is writing to it, so show the snapshot for now.
LIVE = HAS_DB and warehouse_free()
BUSY = HAS_DB and not LIVE

# Everything the buttons open lives in the repo itself (docs/), nothing on outside services.
REPO = "https://github.com/Muhammad-Maharem/Cloud-Retail-Data-Lake-and-Data-Warehouse"
LINKS = {
    "Presentation": f"{REPO}/blob/main/docs/presentation.pdf",
    "Documentation": f"{REPO}/blob/main/docs/documentation.md",
    "GitHub": REPO,
}
DOCS = HERE.parent.parent / "docs"  # the same files, read from disk for the download buttons
TEAM = "Seif · Mohamed · Nourhan · Kerlos · Mohamed · Adel"

THEMES = {
    "light": dict(bg="#F3F1EB", card="#FFFFFF", side="#FBFAF7", line="#E3DFD5", text="#14213D",
                  muted="#5E6778", grid="#EDEAE3", soft="#EEF5F3", input="#FFFFFF",
                  shadow="0 1px 2px rgba(20,33,61,.06), 0 8px 24px rgba(20,33,61,.06)"),
    "dark": dict(bg="#050A16", card="rgba(11,20,40,.78)", side="#060D1D", line="rgba(56,189,248,.22)", text="#E6F6FF",
                 muted="#8DA2C4", grid="rgba(56,189,248,.10)", soft="rgba(34,211,238,.07)", input="#0A1428",
                 shadow="0 0 0 1px rgba(34,211,238,.06), 0 10px 30px rgba(0,0,0,.45)"),
}
NAVY, TEAL, AMBER, CORAL, SKY, VIOLET, OLIVE = "#14213D", "#1F7A70", "#E9A23B", "#D9594C", "#3F88C5", "#7B61C9", "#8A9A5B"
SERIES = [TEAL, AMBER, SKY, CORAL, VIOLET, OLIVE]
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

st.set_page_config(page_title="Toy Store Data Platform", page_icon="🧸", layout="wide",
                   initial_sidebar_state="expanded")

if "theme" not in st.session_state:
    st.session_state.theme = "dark"  # neon is the default look
DARK = st.session_state.theme == "dark"
T = THEMES[st.session_state.theme]
if DARK:  # neon accents: cyan, amber, indigo, rose, violet, lime
    NAVY, TEAL, AMBER, CORAL, SKY, VIOLET, OLIVE = "#0E1A33", "#22D3EE", "#FBBF24", "#FB7185", "#818CF8", "#C084FC", "#A3E635"
    SERIES = [TEAL, VIOLET, AMBER, CORAL, SKY, OLIVE]
GLOW = "rgba(34,211,238,.35)" if DARK else "rgba(31,122,112,.18)"
ACC = TEAL

st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;600;700&family=Inter:wght@400;500;600;700&display=swap');
html, body, [class*="css"], .stApp {{ font-family: 'Inter', sans-serif; }}
.stApp, [data-testid="stHeader"] {{ background: {T['bg']}; }}
.stApp p, .stApp label, .stApp li, .stApp span {{ color: {T['text']}; }}
h1, h2, h3, h4, h5 {{ font-family: 'Space Grotesk', sans-serif !important; color: {T['text']} !important; letter-spacing: -.01em; }}
#MainMenu, footer, [data-testid="stDecoration"] {{ visibility: hidden; }}
.block-container {{ padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1500px; }}
[data-testid="stCaptionContainer"] p {{ color: {T['muted']} !important; }}

[data-testid="stSidebar"] {{ background: {T['side']}; border-right: 1px solid {T['line']}; }}
.side-brand {{ display: flex; gap: 10px; align-items: center; margin: -6px 0 14px 0; }}
.side-brand .logo {{ width: 38px; height: 38px; border-radius: 11px; display: grid; place-items: center; font-size: 20px;
    background: linear-gradient(135deg, {TEAL}, {NAVY}); box-shadow: 0 6px 16px rgba(31,122,112,.35); }}
.side-brand b {{ font-family: 'Space Grotesk', sans-serif; font-size: 17px; color: {T['text']}; display: block; line-height: 1.1; }}
.side-brand span {{ font-size: 12px; color: {T['muted']} !important; }}
.side-h {{ font-family: 'Space Grotesk', sans-serif; font-weight: 700; font-size: 12px; letter-spacing: .12em;
    text-transform: uppercase; color: {T['muted']} !important; margin: 16px 0 4px 0; display: block; }}

[data-testid="stDateInput"] div, [data-testid="stMultiSelect"] div, [data-testid="stSelectbox"] div,
[data-testid="stNumberInput"] div, [data-testid="stTextInput"] div {{
    background-color: {T['input']} !important; color: {T['text']} !important; border-color: {T['line']} !important; }}
.stApp [data-testid="stWidgetLabel"], .stApp [data-testid="stWidgetLabel"] * {{ background-color: transparent !important; }}
[data-testid="stMetricDelta"] {{ background: {T['soft']} !important; }}
[data-testid="stMetricDelta"], [data-testid="stMetricDelta"] * {{ color: {T['muted']} !important; }}
[data-testid="stMetricLabel"] p {{ color: {T['muted']} !important; font-weight: 600; }}
[data-testid="stAlertContainer"] p {{ color: {T['text']} !important; }}
[data-testid="stForm"] {{ background: {T['card']}; border-color: {T['line']}; border-radius: 16px; }}
[data-testid="stDateInput"] input, [data-testid="stSelectbox"] input, [data-testid="stNumberInput"] input,
[data-testid="stTextInput"] input {{ color: {T['text']} !important; -webkit-text-fill-color: {T['text']} !important; }}
[data-testid="stNumberInput"] button {{ background: {T['input']} !important; color: {T['text']} !important; }}
[data-baseweb="tag"] {{ background: {TEAL} !important; border-radius: 8px !important; }}
[data-baseweb="tag"] span {{ color: #FFFFFF !important; }}
[data-baseweb="popover"] ul, [data-baseweb="popover"] li {{ background: {T['input']}; color: {T['text']}; }}

div.stButton button, div.stDownloadButton button, a[data-testid^="stBaseLinkButton"] {{
    background: {T['card']}; color: {T['text']}; border: 1px solid {T['line']}; border-radius: 12px;
    font-weight: 600; transition: all .15s ease; box-shadow: {T['shadow']}; }}
div.stButton button:hover, div.stDownloadButton button:hover, a[data-testid^="stBaseLinkButton"]:hover {{
    border-color: {TEAL}; color: {ACC}; transform: translateY(-1px); }}
div.stButton button:focus:not(:active), div.stDownloadButton button:focus:not(:active) {{
    background: {T['card']}; color: {T['text']}; border-color: {T['line']}; }}
div.stButton button p, div.stDownloadButton button p, a[data-testid^="stBaseLinkButton"] p {{ color: inherit; }}
div.stButton button[kind="primary"], div.stDownloadButton button[kind="primary"] {{
    background: linear-gradient(135deg, {TEAL}, #17625A); color: #fff; border: none; }}
div.stButton button[kind="primary"] p, div.stDownloadButton button[kind="primary"] p {{ color: #fff; }}
div[data-testid="stFormSubmitButton"] > button {{ background: linear-gradient(135deg, {TEAL}, #17625A); border: none;
    color: #FFFFFF; font-weight: 600; border-radius: 12px; height: 48px; }}
div[data-testid="stFormSubmitButton"] > button p {{ color: #FFFFFF; }}

.stTabs [data-baseweb="tab-list"], .stTabs [role="tablist"] {{ flex-wrap: wrap; gap: 10px; background: {T['card']}; padding: 10px; border-radius: 16px;
    border: 1px solid {T['line']}; box-shadow: {T['shadow']}; overflow-x: auto; }}
.stTabs [data-baseweb="tab"], .stTabs [role="tab"] {{ height: 56px; padding: 0 24px; border-radius: 12px; background: transparent; }}
.stTabs [data-baseweb="tab"] p, .stTabs [role="tab"] p {{ color: {T['muted']}; font-weight: 700; font-size: 18px; }}
.stTabs [aria-selected="true"] {{ background: {TEAL if DARK else NAVY} !important; }}
.stTabs [aria-selected="true"] p {{ color: #FFFFFF !important; }}
.stTabs [data-baseweb="tab-highlight"], .stTabs [data-baseweb="tab-border"], .stTabs .react-aria-SelectionIndicator {{ display: none; }}

[data-testid="stPlotlyChart"] {{ background: {T['card']}; border: 1px solid {T['line']}; border-radius: 16px;
    padding: 8px 6px 2px 6px; box-shadow: {T['shadow']}; }}
[data-testid="stMetric"] {{ background: {T['card']}; border: 1px solid {T['line']}; border-radius: 14px;
    padding: 14px 16px; box-shadow: {T['shadow']}; }}
[data-testid="stMetricValue"] {{ color: {T['text']}; font-family: 'Space Grotesk', sans-serif; }}
[data-testid="stDataFrame"] {{ border-radius: 12px; overflow: hidden; border: 1px solid {T['line']}; }}

.hero {{ position: relative; overflow: hidden; border-radius: 22px; padding: 26px 30px;
    background: radial-gradient(1200px 300px at 85% -40%, rgba(233,162,59,.35), transparent 60%),
                linear-gradient(120deg, #14213D 0%, #183A55 55%, #1F7A70 100%);
    box-shadow: 0 14px 40px rgba(20,33,61,.25); }}
.hero:after {{ content: ""; position: absolute; right: -60px; bottom: -80px; width: 260px; height: 260px; border-radius: 50%;
    border: 36px solid rgba(255,255,255,.05); }}
.hero .k {{ color: {AMBER} !important; font-weight: 700; font-size: 12px; letter-spacing: .16em; text-transform: uppercase; }}
.hero .t {{ font-family: 'Space Grotesk', sans-serif; font-size: 34px; font-weight: 700; color: #FFFFFF !important; margin: 6px 0 4px 0; line-height: 1.1; }}
.hero .s {{ color: #C8DCE0 !important; font-size: 15px; margin: 0; max-width: 720px; }}
.hero .pills {{ display: flex; gap: 8px; flex-wrap: wrap; margin-top: 16px; }}
.hero .pill {{ background: rgba(255,255,255,.1); border: 1px solid rgba(255,255,255,.18); color: #EAF2F4 !important;
    border-radius: 999px; padding: 5px 12px; font-size: 13px; }}
.hero .pill b {{ color: #FFFFFF !important; }}
.hero .live {{ display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: #3DDC97; margin-right: 6px;
    animation: pulse 2s infinite; }}
@keyframes pulse {{ 0% {{ box-shadow: 0 0 0 0 rgba(61,220,151,.6); }} 70% {{ box-shadow: 0 0 0 9px rgba(61,220,151,0); }}
    100% {{ box-shadow: 0 0 0 0 rgba(61,220,151,0); }} }}

.chips {{ display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin: 4px 0 14px 0; font-size: 13px; }}
.chips .lbl {{ color: {T['muted']} !important; font-weight: 700; letter-spacing: .1em; font-size: 12px; }}
.chip {{ background: {T['card']}; border: 1px solid {T['line']}; border-radius: 999px; padding: 4px 12px; color: {T['text']}; }}

.kgrid {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 14px; margin: 4px 0 18px 0; }}
@media (max-width: 1100px) {{ .kgrid {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }} }}
.kcard {{ position: relative; background: {T['card']}; border: 1px solid {T['line']}; border-radius: 18px;
    padding: 16px 18px 10px 18px; box-shadow: {T['shadow']}; overflow: hidden; transition: transform .15s ease; }}
.kcard:hover {{ transform: translateY(-2px); }}
.kcard:before {{ content: ""; position: absolute; inset: 0 0 auto 0; height: 4px; background: var(--c); }}
.kcard .top {{ display: flex; justify-content: space-between; align-items: center; }}
.kcard .h {{ font-size: 12px; font-weight: 700; letter-spacing: .1em; text-transform: uppercase; color: {T['muted']} !important; }}
.kcard .ic {{ width: 30px; height: 30px; border-radius: 9px; display: grid; place-items: center; font-size: 15px;
    background: color-mix(in srgb, var(--c) 16%, transparent); }}
.kcard .v {{ font-family: 'Space Grotesk', sans-serif; font-size: 30px; font-weight: 700; color: {T['text']} !important; margin: 6px 0 2px 0; }}
.kcard .f {{ display: flex; justify-content: space-between; font-size: 12px; }}
.kcard .f span {{ color: {T['muted']} !important; }}
.kcard .f .up {{ color: #22A06B !important; font-weight: 700; }}
.kcard .f .down {{ color: {CORAL} !important; font-weight: 700; }}
.kcard svg {{ display: block; margin-top: 8px; }}

.igrid {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 14px; margin: 14px 0 6px 0; }}
@media (max-width: 1100px) {{ .igrid {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }} }}
.ins {{ background: {T['soft']}; border: 1px solid {T['line']}; border-radius: 16px; padding: 14px 16px; }}
.ins .e {{ font-size: 20px; }}
.ins .a {{ font-size: 12px; font-weight: 700; letter-spacing: .1em; text-transform: uppercase; color: {ACC} !important; margin-top: 6px; }}
.ins .b {{ font-size: 14.5px; color: {T['text']} !important; margin-top: 4px; line-height: 1.45; }}
.ins .b b {{ color: {T['text']} !important; }}

.sec {{ margin: 22px 0 10px 0; }}
.sec .k {{ color: {AMBER} !important; font-size: 12px; font-weight: 700; letter-spacing: .14em; text-transform: uppercase; }}
.sec .t {{ font-family: 'Space Grotesk', sans-serif; font-size: 22px; font-weight: 700; color: {T['text']} !important; }}
.sec .d {{ color: {T['muted']} !important; font-size: 14px; }}

.cmp {{ background: {T['card']}; border: 1px solid {T['line']}; border-radius: 16px; padding: 14px 16px; box-shadow: {T['shadow']}; }}
.cmp .h {{ font-size: 12px; font-weight: 700; letter-spacing: .1em; text-transform: uppercase; color: {T['muted']} !important; }}
.cmp .row {{ display: flex; justify-content: space-between; align-items: baseline; margin-top: 6px; }}
.cmp .a {{ font-family: 'Space Grotesk', sans-serif; font-size: 22px; font-weight: 700; color: {T['text']} !important; }}
.cmp .bb {{ color: {T['muted']} !important; font-size: 14px; }}
.cmp .up {{ color: #22A06B !important; font-weight: 700; font-size: 13px; }}
.cmp .down {{ color: {CORAL} !important; font-weight: 700; font-size: 13px; }}

.order {{ background: {T['card']}; border: 1px solid {T['line']}; border-left: 5px solid {AMBER}; border-radius: 14px; padding: 14px 18px; }}
.foot {{ margin-top: 36px; padding: 18px 0 0 0; border-top: 1px solid {T['line']}; display: flex; justify-content: space-between;
    flex-wrap: wrap; gap: 8px; font-size: 13px; }}
.foot span {{ color: {T['muted']} !important; }}

.panel {{ position: relative; overflow: hidden; border-radius: 24px; padding: 46px 42px; min-height: 600px;
    background: radial-gradient(900px 380px at 100% 0%, rgba(233,162,59,.28), transparent 60%),
                linear-gradient(150deg, #14213D 0%, #183A55 60%, #1F7A70 130%);
    box-shadow: 0 20px 50px rgba(20,33,61,.3); }}
.panel:after {{ content: ""; position: absolute; right: -90px; bottom: -110px; width: 340px; height: 340px; border-radius: 50%;
    border: 48px solid rgba(255,255,255,.05); }}
.panel .kicker {{ color: {AMBER} !important; font-weight: 700; letter-spacing: .14em; text-transform: uppercase; font-size: 13px; }}
.panel .bt {{ font-family: 'Space Grotesk', sans-serif; color: #FFFFFF !important; font-size: 48px; font-weight: 700; line-height: 1.04; margin: 14px 0 14px 0; }}
.panel .lead {{ color: #C8DCE0 !important; font-size: 16px; line-height: 1.6; max-width: 500px; }}
.stats {{ display: flex; gap: 12px; margin-top: 28px; flex-wrap: wrap; }}
.stat {{ background: rgba(255,255,255,.08); border: 1px solid rgba(255,255,255,.14); border-radius: 14px; padding: 14px 16px; min-width: 130px; }}
.stat b {{ display: block; font-family: 'Space Grotesk', sans-serif; font-size: 24px; color: #8FE3D3 !important; }}
.stat span {{ color: #C8DCE0 !important; font-size: 13px; }}
.feat {{ margin-top: 26px; display: grid; grid-template-columns: 1fr 1fr; gap: 8px 18px; max-width: 520px; }}
.feat span {{ color: #DCE8EA !important; font-size: 14px; }}
.team {{ color: #9FB4C4 !important; font-size: 13px; margin-top: 30px; }}
.signin h2 {{ font-size: 34px; margin-bottom: 2px; }}
.signin p {{ color: {T['muted']} !important; }}
</style>
""", unsafe_allow_html=True)


# ---------- motion and neon ----------
# Entry animations run in both themes; the glow, glass and grid only in the neon (dark) theme.
st.markdown(f"""
<style>
@keyframes enter {{ from {{ opacity: 0; transform: translateY(18px) scale(.985); filter: blur(3px); }}
                    to {{ opacity: 1; transform: none; filter: none; }} }}
@keyframes glowpulse {{ 0%,100% {{ box-shadow: 0 0 14px {GLOW}; }} 50% {{ box-shadow: 0 0 30px {GLOW}; }} }}
@keyframes sheen {{ to {{ background-position: 200% center; }} }}
@keyframes drift {{ to {{ background-position: 0 44px, 44px 0, 0 0, 0 0; }} }}
@keyframes spin {{ to {{ transform: rotate(360deg); }} }}
.hero, .kcard, .ins, .cmp, .sec, .order, [data-testid="stPlotlyChart"], [data-testid="stMetric"],
[data-testid="stDataFrame"], .gate, .gate-stats {{ animation: enter .7s cubic-bezier(.2,.7,.2,1) both; }}
.kgrid .kcard:nth-child(1) {{ animation-delay: .05s }} .kgrid .kcard:nth-child(2) {{ animation-delay: .1s }}
.kgrid .kcard:nth-child(3) {{ animation-delay: .15s }} .kgrid .kcard:nth-child(4) {{ animation-delay: .2s }}
.kgrid .kcard:nth-child(5) {{ animation-delay: .25s }} .kgrid .kcard:nth-child(6) {{ animation-delay: .3s }}
.kgrid .kcard:nth-child(7) {{ animation-delay: .35s }} .kgrid .kcard:nth-child(8) {{ animation-delay: .4s }}
.igrid .ins:nth-child(2) {{ animation-delay: .1s }} .igrid .ins:nth-child(3) {{ animation-delay: .2s }}
.igrid .ins:nth-child(4) {{ animation-delay: .3s }}
[data-testid="stPlotlyChart"] {{ animation-delay: .15s; transition: box-shadow .25s, border-color .25s, transform .25s; }}
[data-testid="stPlotlyChart"]:hover {{ border-color: {TEAL}; box-shadow: 0 0 26px {GLOW}; }}
.kcard:hover {{ box-shadow: 0 0 26px color-mix(in srgb, var(--c) 40%, transparent); border-color: var(--c); }}
.ins, .cmp {{ transition: transform .2s, box-shadow .2s, border-color .2s; }}
.ins:hover, .cmp:hover {{ transform: translateY(-3px); border-color: {TEAL}; box-shadow: 0 0 22px {GLOW}; }}

/* sign-in gate */
.gate {{ text-align: center; padding: 34px 28px 16px; margin-top: 18px; border-radius: 26px; position: relative;
    background: {T['card']}; border: 1px solid {T['line']}; box-shadow: 0 0 40px {GLOW}; backdrop-filter: blur(10px); }}
.gate .badge {{ display: inline-flex; align-items: center; gap: 6px; padding: 6px 14px; border-radius: 999px; font-size: 11px;
    font-weight: 700; letter-spacing: .18em; color: {TEAL} !important; border: 1px solid {TEAL}; box-shadow: 0 0 14px {GLOW}; }}
.gate .live, .hero .live {{ display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: #3DDC97;
    animation: pulse 2s infinite; }}
.orb {{ position: relative; width: 96px; height: 96px; margin: 22px auto 10px; }}
.orb .ring {{ position: absolute; inset: 0; border-radius: 50%; border: 2px solid transparent; border-top-color: {TEAL};
    border-right-color: {VIOLET}; animation: spin 3.2s linear infinite; filter: drop-shadow(0 0 6px {TEAL}); }}
.orb .r2 {{ inset: 12px; animation-duration: 2.2s; animation-direction: reverse; border-top-color: {VIOLET}; border-right-color: {AMBER}; }}
.orb .core {{ position: absolute; inset: 26px; border-radius: 50%; display: grid; place-items: center; font-size: 26px;
    background: radial-gradient(circle, {GLOW}, transparent 70%); }}
.gate .gt {{ font-family: 'Space Grotesk', sans-serif; font-size: 50px; font-weight: 700; letter-spacing: .08em; line-height: 1;
    background: linear-gradient(90deg, {TEAL}, {VIOLET}, {TEAL}); background-size: 200% auto; -webkit-background-clip: text;
    background-clip: text; color: transparent !important; animation: sheen 4s linear infinite;
    filter: drop-shadow(0 0 14px {GLOW}); }}
.gate .gs {{ font-family: 'Space Grotesk', sans-serif; font-size: 22px; font-weight: 700; letter-spacing: .32em; margin-top: 6px;
    color: {T['text']} !important; }}
.gate .gl {{ font-size: 13px; letter-spacing: .14em; text-transform: uppercase; color: {T['muted']} !important; margin-top: 10px; }}
.gate-stats {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; margin-top: 14px; animation-delay: .2s; }}
.gate-stats div {{ text-align: center; border: 1px solid {T['line']}; border-radius: 14px; padding: 10px; background: {T['card']}; }}
.gate-stats b {{ display: block; font-family: 'Space Grotesk', sans-serif; font-size: 20px; color: {TEAL} !important; }}
.gate-stats span {{ font-size: 12px; color: {T['muted']} !important; }}
.gate-team {{ text-align: center; font-size: 12.5px; color: {T['muted']} !important; margin-top: 14px; letter-spacing: .04em; }}
[data-testid="stForm"] {{ border: 1px solid {T['line']} !important; border-radius: 18px !important; background: {T['card']} !important;
    box-shadow: 0 0 24px {GLOW}; animation: enter .7s .1s both; }}
[data-testid="stForm"] input {{ height: 46px; font-size: 15px; }}
div[data-testid="stFormSubmitButton"] > button {{ background: linear-gradient(90deg, {TEAL}, {VIOLET}) !important; letter-spacing: .12em;
    box-shadow: 0 0 22px {GLOW}; transition: transform .15s, box-shadow .15s; }}
div[data-testid="stFormSubmitButton"] > button:hover {{ transform: translateY(-1px); box-shadow: 0 0 34px {GLOW}; }}
div[data-testid="stFormSubmitButton"] > button p {{ color: {'#04111F' if DARK else '#FFFFFF'} !important; font-weight: 800; }}
</style>
""", unsafe_allow_html=True)

if DARK:
    st.markdown(f"""
<style>
.stApp {{ background:
    linear-gradient(rgba(56,189,248,.045) 1px, transparent 1px),
    linear-gradient(90deg, rgba(56,189,248,.045) 1px, transparent 1px),
    radial-gradient(900px 500px at 8% -5%, rgba(168,85,247,.18), transparent 60%),
    radial-gradient(900px 600px at 100% 0%, rgba(34,211,238,.14), transparent 60%), {T['bg']};
    background-size: 44px 44px, 44px 44px, auto, auto; animation: drift 9s linear infinite; }}
[data-testid="stHeader"] {{ background: transparent; }}
[data-testid="stSidebar"] {{ background: linear-gradient(180deg, #071022, #050A16); border-right: 1px solid {T['line']};
    box-shadow: 4px 0 30px rgba(34,211,238,.06); }}
.side-brand .logo {{ background: linear-gradient(135deg, {TEAL}, {VIOLET}); box-shadow: 0 0 18px {GLOW}; }}
.side-h {{ color: {TEAL} !important; text-shadow: 0 0 10px {GLOW}; }}
.hero {{ background: linear-gradient(120deg, rgba(14,26,51,.85), rgba(10,18,38,.9)) padding-box,
    linear-gradient(90deg, {TEAL}, {VIOLET}, {AMBER}, {TEAL}) border-box; border: 1.5px solid transparent;
    background-size: auto, 300% 100%; animation: enter .7s both, sheen 8s linear infinite; box-shadow: 0 0 40px rgba(34,211,238,.18); }}
.hero .t {{ background: linear-gradient(90deg, #FFFFFF, {TEAL}, {VIOLET}); -webkit-background-clip: text; background-clip: text;
    color: transparent !important; filter: drop-shadow(0 0 12px {GLOW}); letter-spacing: .02em; }}
.hero .k {{ color: {TEAL} !important; text-shadow: 0 0 10px {GLOW}; }}
.hero .pill {{ background: rgba(34,211,238,.06); border-color: rgba(34,211,238,.3); }}
.kcard {{ backdrop-filter: blur(8px); }}
.kcard:before {{ box-shadow: 0 0 14px var(--c); }}
.kcard .v {{ text-shadow: 0 0 18px color-mix(in srgb, var(--c) 55%, transparent); }}
.kcard .ic {{ box-shadow: 0 0 12px color-mix(in srgb, var(--c) 45%, transparent); }}
.sec .k {{ color: {VIOLET} !important; text-shadow: 0 0 10px rgba(192,132,252,.5); }}
.sec .t {{ background: linear-gradient(90deg, {T['text']}, {TEAL}); -webkit-background-clip: text; background-clip: text;
    color: transparent !important; }}
.ins {{ background: linear-gradient(160deg, rgba(34,211,238,.08), rgba(168,85,247,.06)); }}
.ins .a {{ color: {TEAL} !important; }}
.stTabs [data-baseweb="tab-list"], .stTabs [role="tablist"] {{ background: rgba(10,20,40,.7); backdrop-filter: blur(8px); }}
.stTabs [aria-selected="true"] {{ background: linear-gradient(90deg, {TEAL}, {VIOLET}) !important; box-shadow: 0 0 20px {GLOW}; }}
.stTabs [aria-selected="true"] p {{ color: #04111F !important; font-weight: 800; }}
div.stButton button, div.stDownloadButton button, a[data-testid^="stBaseLinkButton"] {{
    background: rgba(10,20,40,.7); border: 1px solid rgba(34,211,238,.35); }}
div.stButton button:hover, div.stDownloadButton button:hover, a[data-testid^="stBaseLinkButton"]:hover {{
    box-shadow: 0 0 20px {GLOW}; color: {TEAL}; border-color: {TEAL}; }}
div.stButton button[kind="primary"], div.stDownloadButton button[kind="primary"] {{
    background: linear-gradient(90deg, {TEAL}, {VIOLET}); box-shadow: 0 0 18px {GLOW}; }}
div.stButton button[kind="primary"] p, div.stDownloadButton button[kind="primary"] p {{ color: #04111F !important; font-weight: 800; }}
[data-testid="stPlotlyChart"], [data-testid="stMetric"] {{ backdrop-filter: blur(8px); }}
[data-baseweb="tag"] {{ background: linear-gradient(90deg, rgba(34,211,238,.85), rgba(168,85,247,.85)) !important; }}
[data-baseweb="tag"] span {{ color: #04111F !important; font-weight: 700; }}
.gate-bg {{ display: none; }}
</style>""", unsafe_allow_html=True)


# ---------- sign-in ----------
def credentials():
    try:
        auth = st.secrets["auth"]
        return str(auth["username"]), str(auth["password"])
    except Exception:
        return None


SHORT = {"Presentation": "📽 Deck", "Documentation": "📘 Docs", "GitHub": "🐙 GitHub"}


def links_row(short=False):
    cols = st.columns(len(LINKS))
    for col, (label, url) in zip(cols, LINKS.items()):
        col.link_button(SHORT[label] if short else label, url, width="stretch", help=label)


creds = credentials()
if creds and not st.session_state.get("signed_in"):
    st.markdown('<div class="gate-bg"></div>', unsafe_allow_html=True)
    top = st.columns([1.2, 3, 1.2])
    top[0].link_button("📽  Presentation (PDF)", LINKS["Presentation"], width="stretch")
    top[2].link_button("📘  Documentation", LINKS["Documentation"], width="stretch")
    _, mid, _ = st.columns([1, 1.15, 1])
    with mid:
        st.markdown(f"""
        <div class="gate">
          <div class="badge"><span class="live"></span>TEAM ACCESS · DEPI</div>
          <div class="orb"><div class="ring r1"></div><div class="ring r2"></div><div class="core">🧸</div></div>
          <div class="gt">TOY STORE</div>
          <div class="gs">DATA PLATFORM</div>
          <div class="gl">Fabric · Airflow · Kafka · dbt · DuckDB</div>
        </div>""", unsafe_allow_html=True)
        with st.form("signin", clear_on_submit=False):
            user = st.text_input("Username", placeholder="Username", label_visibility="collapsed")
            pwd = st.text_input("Password", type="password", placeholder="Password", label_visibility="collapsed")
            ok = st.form_submit_button("ENTER THE DASHBOARD  →", width="stretch")
        if ok:
            if hmac.compare_digest(user.strip(), creds[0]) and hmac.compare_digest(pwd, creds[1]):
                st.session_state["signed_in"] = True
                st.session_state["user"] = user.strip()
                st.rerun()
            else:
                st.error("Wrong username or password.")
        st.markdown(f"""<div class="gate-stats">
          <div><b>40,025</b><span>order items</span></div><div><b>$1.85M</b><span>net revenue</span></div>
          <div><b>300/300</b><span>bad rows caught</span></div></div>
          <div class="gate-team">{TEAM}</div>""", unsafe_allow_html=True)
    st.stop()


# ---------- data ----------
@st.cache_resource
def connection():
    """The Parquet snapshot as views: what the online app reads, and the fallback while a load runs."""
    con = duckdb.connect()
    for f in SNAPSHOT.glob("*.parquet"):
        schema, table = f.stem.split(".", 1)
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        con.execute(f"CREATE VIEW {schema}.{table} AS SELECT * FROM read_parquet('{f.as_posix()}')")
    return con


@st.cache_data(ttl=60)
def _q(sql, live):
    if live:
        for _ in range(5):
            try:
                con = duckdb.connect(DB, read_only=True)
            except duckdb.IOException:  # a load started meanwhile: wait a moment
                time.sleep(1)
                continue
            try:
                return con.sql(sql).df()
            except duckdb.CatalogException:  # a table the warehouse has not built yet: use the snapshot
                break
            finally:
                con.close()
    with connection().cursor() as cur:
        return cur.sql(sql).df()


def q(sql):
    return _q(sql, LIVE)


CHANNEL = """CASE WHEN s.website_session_id IS NULL THEN 'Unknown'
                  WHEN s.utm_source IS NULL AND s.http_referer IS NULL THEN 'Direct'
                  WHEN s.utm_source IS NULL THEN 'Organic Search'
                  WHEN s.utm_source = 'socialbook' THEN 'Paid Social'
                  ELSE 'Paid Search' END"""
SOURCE = """CASE WHEN s.website_session_id IS NULL THEN 'unknown'
                 WHEN s.utm_source IS NOT NULL THEN s.utm_source
                 WHEN s.http_referer IS NOT NULL THEN COALESCE(NULLIF(regexp_extract(s.http_referer, 'www\\.([a-z]+)\\.', 1), ''), NULLIF(regexp_extract(s.http_referer, '://([^/]+)', 1), ''), 'referral')
                 ELSE 'direct' END"""


@st.cache_data(ttl=60)
def items(live):
    """One row per order item, already joined to its date, time, product, device, channel and source."""
    df = q(f"""SELECT f.order_id, d.date_day, f.order_time_key, p.product_name AS product, v.device_type AS device,
                      {CHANNEL} AS channel, {SOURCE} AS source,
                      CAST(f.price_usd AS DOUBLE) AS gross, CAST(f.refund_amount_usd AS DOUBLE) AS refund,
                      CAST(f.net_revenue_usd AS DOUBLE) AS net, CAST(f.gross_margin_usd AS DOUBLE) AS margin
               FROM main_dwh.fact_order_items f
               JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
               JOIN main_dwh.dim_product p USING (product_key)
               JOIN main_dwh.dim_device v USING (device_key)
               LEFT JOIN ods.orders o USING (order_id)
               LEFT JOIN ods.website_sessions s ON o.website_session_id = s.website_session_id""")
    df["date_day"] = pd.to_datetime(df["date_day"]).dt.date
    df["status"] = np.where(df["refund"] > 0, "Refunded", "Kept")
    df["hour"] = (df["order_time_key"].fillna(0) // 100).astype(int)
    df["weekday"] = pd.to_datetime(df["date_day"]).dt.dayofweek
    df["year"] = pd.to_datetime(df["date_day"]).dt.year
    df["order_size"] = df.groupby("order_id")["order_id"].transform("size")
    return df


@st.cache_data(ttl=60)
def sessions_daily(live):
    """Sessions, orders and order revenue per day, channel and source (for funnels and conversion)."""
    df = q(f"""SELECT CAST(s.created_at AS DATE) AS day, {CHANNEL} AS channel, {SOURCE} AS source,
                      COUNT(*) AS sessions, COUNT(o.order_id) AS orders, COALESCE(SUM(o.price_usd), 0) AS revenue
               FROM ods.website_sessions s LEFT JOIN ods.orders o USING (website_session_id)
               GROUP BY 1, 2, 3""")
    df["day"] = pd.to_datetime(df["day"]).dt.date
    return df


if BUSY:
    st.info("⏳ Airflow is loading new data into the warehouse right now, so this page shows the last snapshot. "
            "It switches back to live data by itself in a few seconds: press R to refresh.")
data = items(LIVE)
FIRST, LAST = min(data.date_day), max(data.date_day)
PRODUCTS = sorted(data["product"].unique())
DEVICES = sorted(data["device"].unique())
CHANNELS = sorted(data["channel"].unique())
STATUSES = ["Kept", "Refunded"]
YEARS = sorted(data["year"].unique().tolist())


# ---------- filters ----------
def reset_filters():
    st.session_state.update(date_from=FIRST, date_to=LAST, f_product=PRODUCTS, f_device=DEVICES,
                            f_channel=CHANNELS, f_status=STATUSES, quick="All")


def quick_range(name):
    start = {
        "30D": LAST - timedelta(days=29), "90D": LAST - timedelta(days=89),
        "QTD": date(LAST.year, 3 * ((LAST.month - 1) // 3) + 1, 1), "YTD": date(LAST.year, 1, 1),
        "12M": LAST - timedelta(days=364), "All": FIRST,
    }[name]
    st.session_state.update(date_from=max(start, FIRST), date_to=LAST, quick=name)


def toggle_theme():
    st.session_state.theme = "light" if DARK else "dark"


if "date_from" not in st.session_state:
    reset_filters()

with st.sidebar:
    st.markdown(f"""<div class="side-brand"><div class="logo">🧸</div><div><b>Toy Store</b>
    <span>{'Live warehouse' if LIVE else 'Online snapshot'}</span></div></div>""", unsafe_allow_html=True)
    c1, c2 = st.columns(2)
    c1.button("☀️ Light" if DARK else "✨ Neon", on_click=toggle_theme, width="stretch")
    c2.button("↺ Reset", on_click=reset_filters, width="stretch", help="Reset all filters")
    st.markdown('<span class="side-h">📅 Date range</span>', unsafe_allow_html=True)
    st.date_input("From", key="date_from", min_value=FIRST, max_value=LAST)
    st.date_input("To", key="date_to", min_value=FIRST, max_value=LAST)
    st.caption(f"Data covers {FIRST:%d %b %Y} – {LAST:%d %b %Y}.")
    st.markdown('<span class="side-h">🧸 Product</span>', unsafe_allow_html=True)
    st.multiselect("Product", PRODUCTS, key="f_product", label_visibility="collapsed")
    st.markdown('<span class="side-h">💻 Device</span>', unsafe_allow_html=True)
    st.multiselect("Device", DEVICES, key="f_device", label_visibility="collapsed")
    st.markdown('<span class="side-h">📣 Traffic channel</span>', unsafe_allow_html=True)
    st.multiselect("Channel", CHANNELS, key="f_channel", label_visibility="collapsed")
    st.markdown('<span class="side-h">↩ Item status</span>', unsafe_allow_html=True)
    st.multiselect("Status", STATUSES, key="f_status", label_visibility="collapsed")
    st.caption("An empty box means all values.")
    files = [("📽 Presentation (PDF)", "presentation.pdf", "application/pdf"),
             ("📘 Documentation (PDF)", "documentation.pdf", "application/pdf"),
             ("📝 Documentation (Markdown)", "documentation.md", "text/markdown")]
    if any((DOCS / name).exists() for _, name, _ in files):
        st.markdown('<span class="side-h">📁 Project files</span>', unsafe_allow_html=True)
        for label, name, mime in files:
            if (DOCS / name).exists():
                st.download_button(label, (DOCS / name).read_bytes(), file_name=name, mime=mime, width="stretch",
                                   key=f"dl_{name}")
    if creds:
        st.markdown('<span class="side-h">👤 Account</span>', unsafe_allow_html=True)
        st.caption(f"Signed in as **{st.session_state.get('user', creds[0])}**")
        if st.button("Sign out", width="stretch"):
            st.session_state["signed_in"] = False
            st.rerun()

d_from, d_to = sorted([st.session_state.date_from, st.session_state.date_to])
pick = {k: (st.session_state[k] or opts) for k, opts in
        [("f_product", PRODUCTS), ("f_device", DEVICES), ("f_channel", CHANNELS), ("f_status", STATUSES)]}


def apply_filters(df, start, end):
    return df[(df.date_day >= start) & (df.date_day <= end)
              & df["product"].isin(pick["f_product"]) & df["device"].isin(pick["f_device"])
              & df["channel"].isin(pick["f_channel"]) & df["status"].isin(pick["f_status"])]


f = apply_filters(data, d_from, d_to)
S_ALL = sessions_daily(LIVE)
s = S_ALL[(S_ALL.day >= d_from) & (S_ALL.day <= d_to) & S_ALL["channel"].isin(pick["f_channel"])]


# ---------- helpers ----------
def kpis(df):
    orders = df["order_id"].nunique()
    gross, refund, net, margin = df.gross.sum(), df.refund.sum(), df.net.sum(), df.margin.sum()
    return dict(net=net, orders=orders, items=len(df), aov=(gross / orders if orders else 0),
                refund_rate=(df.status.eq("Refunded").mean() if len(df) else 0), refund=refund,
                margin=margin, margin_pct=(margin / gross if gross else 0), gross=gross,
                ipo=(len(df) / orders if orders else 0))


def monthly(df):
    m = df.assign(month=pd.to_datetime(df.date_day).dt.to_period("M").dt.to_timestamp(),
                  refunded=df.status.eq("Refunded"))
    g = m.groupby("month").agg(net=("net", "sum"), gross=("gross", "sum"), refund=("refund", "sum"),
                               margin=("margin", "sum"), items=("net", "size"), orders=("order_id", "nunique"),
                               refunded=("refunded", "sum")).reset_index()
    g["aov"] = g.gross / g.orders.where(g.orders > 0)
    g["refund_rate"] = g.refunded / g["items"]
    g["margin_pct"] = g.margin / g.gross.where(g.gross > 0)
    return g.fillna(0)


def money(v, dec=2):
    a = abs(v)
    if a >= 1e6:
        return f"${v / 1e6:,.{dec}f}M"
    if a >= 1e3:
        return f"${v / 1e3:,.1f}K"
    return f"${v:,.2f}"


def spark(values, color, w=240, h=44):
    vals = [float(v) for v in values]
    if len(vals) < 2:
        return f'<svg width="100%" height="{h}"></svg>'
    lo, hi = min(vals), max(vals)
    span = (hi - lo) or 1
    pts = [(i * w / (len(vals) - 1), h - 5 - (v - lo) / span * (h - 10)) for i, v in enumerate(vals)]
    line = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
    gid = "g" + color.strip("#")
    lx, ly = pts[-1]
    return (f'<svg width="100%" height="{h}" viewBox="0 0 {w} {h}" preserveAspectRatio="none">'
            f'<defs><linearGradient id="{gid}" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="{color}" stop-opacity=".28"/>'
            f'<stop offset="1" stop-color="{color}" stop-opacity="0"/></linearGradient></defs>'
            f'<polygon points="0,{h} {line} {w},{h}" fill="url(#{gid})"/>'
            f'<polyline points="{line}" fill="none" stroke="{color}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>'
            f'<circle cx="{lx:.1f}" cy="{ly:.1f}" r="3" fill="{color}"/></svg>')


def full_months(m):
    """Drop the last month when the data stops before its end (it would look like a drop)."""
    if len(m) and LAST < (pd.Timestamp(LAST) + pd.offsets.MonthEnd(0)).date():
        return m[m.month < pd.Timestamp(LAST.year, LAST.month, 1)]
    return m


def change(series, good_up=True):
    if len(series) < 2:
        return ""
    prev, last = float(series.iloc[-2]), float(series.iloc[-1])
    if not prev:
        return ""
    ch = (last - prev) / abs(prev)
    good = (ch >= 0) == good_up
    return f'<span class="{"up" if good else "down"}">{"▲" if ch >= 0 else "▼"} {abs(ch):.0%} m/m</span>'


def section(kicker, title, desc=""):
    st.markdown(f'<div class="sec"><div class="k">{kicker}</div><div class="t">{title}</div>'
                + (f'<div class="d">{desc}</div>' if desc else "") + "</div>", unsafe_allow_html=True)


def style(fig, height=340, title=None):
    fig.update_layout(height=height, margin=dict(t=54 if title else 16, b=30, l=10, r=10),
                      paper_bgcolor=T["card"], plot_bgcolor=T["card"],
                      title=dict(text=title, x=0.01, xanchor="left"),
                      font=dict(family="Inter, Arial, sans-serif", color=T["muted"], size=12),
                      title_font=dict(family="Space Grotesk, Arial, sans-serif", size=17, color=T["text"]),
                      legend=dict(orientation="h", y=1.1, x=1, xanchor="right", title_text="", bgcolor="rgba(0,0,0,0)"),
                      hoverlabel=dict(bgcolor=T["card"], font_color=T["text"], bordercolor=T["line"]),
                      colorway=SERIES)
    fig.update_xaxes(showgrid=False, linecolor=T["line"], automargin=True)
    fig.update_yaxes(gridcolor=T["grid"], zerolinecolor=T["grid"], automargin=True)
    fig.update_traces(selector=dict(type="heatmap"), textfont=dict(color=T["text"]))
    return fig


def chart(fig):
    st.plotly_chart(fig, width="stretch", theme=None, config={"displaylogo": False})


K = kpis(f)
M = monthly(f) if len(f) else pd.DataFrame()
MF = full_months(M) if len(M) else M

if LIVE:
    source_txt = "live DuckDB warehouse"
else:
    snap = SNAPSHOT / "snapshot.json"
    source_txt = f"snapshot taken {json.loads(snap.read_text()).get('taken_at', '')}" if snap.exists() else "snapshot"


# ---------- report ----------
def report_html():
    def by(col):
        return (f.groupby(col).agg(items=("net", "size"), orders=("order_id", "nunique"),
                                   net_revenue=("net", "sum"), refunds=("refund", "sum"))
                .sort_values("net_revenue", ascending=False).round(2).reset_index())
    if M.empty:
        mm = pd.DataFrame(columns=["month", "orders", "items", "net", "refund", "margin"])
    else:
        mm = M[["month", "orders", "items", "net", "refund", "margin"]].copy()
        mm["month"] = pd.to_datetime(mm["month"]).dt.strftime("%Y-%m")
    boxes = "".join(f'<div class="c"><span>{a}</span><b>{b}</b></div>' for a, b in [
        ("Net revenue", money(K["net"])), ("Orders", f"{K['orders']:,}"), ("Items sold", f"{K['items']:,}"),
        ("Average order value", f"${K['aov']:,.2f}"), ("Gross margin", money(K["margin"])),
        ("Margin %", f"{K['margin_pct']:.1%}"), ("Refund rate", f"{K['refund_rate']:.1%}"),
        ("Refund amount", money(K["refund"]))])
    filt = (f"{d_from} to {d_to} · products: {', '.join(pick['f_product'])} · devices: {', '.join(pick['f_device'])}"
            f" · channels: {', '.join(pick['f_channel'])} · status: {', '.join(pick['f_status'])}")

    def tbl(df):
        return df.to_html(index=False, border=0, float_format=lambda v: f"{v:,.2f}")
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Toy Store sales report</title>
<style>body{{font-family:Inter,Arial,sans-serif;color:#14213D;max-width:980px;margin:0 auto;padding:0 24px 40px;background:#F3F1EB}}
.hd{{background:linear-gradient(120deg,#14213D,#183A55 55%,#1F7A70);color:#fff;padding:28px;border-radius:0 0 20px 20px}}
.hd h1{{margin:0;font-size:28px}} .hd p{{margin:6px 0 0;color:#C8DCE0;font-size:13px}}
.g{{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:22px 0}}
.c{{background:#fff;border-radius:14px;padding:14px;border-top:4px solid #1F7A70}}
.c span{{font-size:12px;color:#5E6778;text-transform:uppercase;letter-spacing:.08em}}
.c b{{display:block;font-size:22px;margin-top:4px}} h2{{color:#1F7A70;margin-top:30px}}
table{{border-collapse:collapse;width:100%;font-size:14px;background:#fff}}
th,td{{text-align:left;padding:8px 12px;border-bottom:1px solid #E3DFD5}} th{{background:#14213D;color:#fff}}
.f{{color:#5E6778;font-size:12px}} @media print{{body{{background:#fff}}}}</style></head><body>
<div class="hd"><h1>🧸 Toy Store Data Platform · sales report</h1>
<p>Generated {datetime.now():%Y-%m-%d %H:%M} · data: {source_txt}</p><p>Filters: {filt}</p></div>
<div class="g">{boxes}</div>
<h2>By product</h2>{tbl(by('product'))}<h2>By traffic channel</h2>{tbl(by('channel'))}
<h2>By device</h2>{tbl(by('device'))}<h2>By month</h2>{tbl(mm)}
<p class="f">DEPI Data Engineering track · {TEAM}</p></body></html>"""


# ---------- header ----------
last = q("""SELECT run_id, load_type, MAX(logged_at) logged_at, SUM(rows_loaded) rows_loaded, MAX(watermark_after) watermark
            FROM ops.load_log GROUP BY 1, 2 ORDER BY logged_at DESC LIMIT 1""")
runs = int(q("SELECT COUNT(DISTINCT run_id) n FROM ops.load_log")["n"].iloc[0])
pills = ""
if len(last):
    r = last.iloc[0]
    ago = max(datetime.now(timezone.utc).replace(tzinfo=None) - pd.Timestamp(r.logged_at).to_pydatetime(), timedelta(0))
    ago_txt = (f"{int(ago.total_seconds() // 60)} min ago" if ago < timedelta(hours=1)
               else f"{int(ago.total_seconds() // 3600)} h ago" if ago < timedelta(days=2) else f"{ago.days} days ago")
    wm_txt = f" · watermark {pd.Timestamp(r.watermark):%d %b %Y}" if pd.notna(r.watermark) else ""
    pills = (f'<span class="pill"><span class="live"></span><b>{"Live" if LIVE else "Snapshot"}</b> · {source_txt}</span>'
             f'<span class="pill">Last load <b>{r.load_type}</b> · {int(r.rows_loaded):,} rows · {ago_txt}</span>'
             f'<span class="pill"><b>{runs}</b> run(s){wm_txt}</span>'
             f'<span class="pill">Airflow → Kafka → dbt → DuckDB</span>')

h1, h2 = st.columns([2.3, 1])
with h1:
    hello = f"Hi {st.session_state['user'].split()[0]} · " if st.session_state.get("user") else ""
    st.markdown(f"""<div class="hero"><div class="k">{hello}DEPI · Data Engineering track</div>
    <div class="t">Toy Store Data Platform</div>
    <p class="s">Sales, the paths people take to a purchase, and the health of the pipeline that feeds them,
    from a star schema built by dbt on DuckDB.</p><div class="pills">{pills}</div></div>""", unsafe_allow_html=True)
with h2:
    st.download_button("⬇  Download report (HTML)", report_html() if not f.empty else "",
                       file_name=f"toystore_report_{d_from}_{d_to}.html",
                       mime="text/html", width="stretch", type="primary", disabled=f.empty)
    st.download_button("⬇  Filtered order items (CSV)",
                       f.drop(columns=["order_time_key", "weekday", "year", "order_size"], errors="ignore").to_csv(index=False) if not f.empty else "",
                       file_name="order_items_filtered.csv", mime="text/csv", width="stretch", disabled=f.empty)
    links_row(short=True)

st.markdown("<div style='height:10px'></div>", unsafe_allow_html=True)
qr = st.columns([1, 1, 1, 1, 1, 1, 5])
for col, name in zip(qr, ["30D", "90D", "QTD", "YTD", "12M", "All"]):
    col.button(name, key=f"q_{name}", on_click=quick_range, args=(name,), width="stretch",
               type="primary" if st.session_state.get("quick") == name else "secondary")
with qr[-1]:
    def chip(sel, opts, icon):
        return f'<span class="chip">{icon} {"All" if set(sel) == set(opts) else ", ".join(sel)}</span>'
    st.markdown(f"""<div class="chips"><span class="lbl">ACTIVE</span>
    <span class="chip">📅 {d_from:%d %b %Y} → {d_to:%d %b %Y}</span>
    {chip(pick['f_product'], PRODUCTS, '🧸')}{chip(pick['f_device'], DEVICES, '💻')}
    {chip(pick['f_channel'], CHANNELS, '📣')}{chip(pick['f_status'], STATUSES, '↩')}</div>""", unsafe_allow_html=True)

if f.empty:
    st.warning("No order items match these filters. Widen the date range or press ↺ Reset in the sidebar.")
    st.stop()

cards = [
    ("Net revenue", "💰", money(K["net"]), "after refunds", "net", TEAL, True),
    ("Orders", "📦", f"{K['orders']:,}", f"{K['ipo']:.2f} items / order", "orders", SKY, True),
    ("Items sold", "🧸", f"{K['items']:,}", "order lines", "items", VIOLET, True),
    ("Avg order value", "🧾", f"${K['aov']:,.2f}", "gross / orders", "aov", AMBER, True),
    ("Gross margin", "📈", money(K["margin"]), "price minus cost", "margin", TEAL, True),
    ("Margin %", "🎯", f"{K['margin_pct']:.1%}", "of gross revenue", "margin_pct", SKY, True),
    ("Refund rate", "↩️", f"{K['refund_rate']:.1%}", "items refunded", "refund_rate", CORAL, False),
    ("Refund amount", "💸", money(K["refund"]), "money returned", "refund", AMBER, False),
]
html = "".join(f"""<div class="kcard" style="--c:{c}"><div class="top"><div class="h">{h}</div><div class="ic">{ic}</div></div>
<div class="v">{v}</div><div class="f"><span>{sub}</span>{change(MF[col], up) if len(MF) else ''}</div>
{spark(MF[col].tolist() if len(MF) else [], c)}</div>""" for h, ic, v, sub, col, c, up in cards)
st.markdown(f'<div class="kgrid">{html}</div>', unsafe_allow_html=True)

(T_OVER, T_PROD, T_CHAN, T_FUN, T_CUST, T_TIME, T_CMP, T_EXP, T_ASK, T_MOD, T_PIPE) = st.tabs(
    ["📊 Overview", "🧸 Products", "📣 Channels", "🧭 Funnel & A/B", "👥 Customers", "🕒 Time patterns", "⚖️ Compare",
     "🔎 Explorer", "🤖 Ask your data", "🧬 Modeling", "🛡️ Pipeline"])

# ======================= Overview =======================
with T_OVER:
    ins = []
    if len(MF):
        best = MF.loc[MF.net.idxmax()]
        ins.append(("🏆", "Best month", f"<b>{pd.Timestamp(best.month):%B %Y}</b> brought {money(best.net)} from "
                                         f"{int(best.orders):,} orders."))
    pr = f.groupby("product").net.sum().sort_values(ascending=False)
    pr_sum = pr.sum()
    if pr_sum > 0:
        ins.append(("🧸", "Top product", f"<b>{pr.index[0]}</b> makes {pr.iloc[0] / pr_sum:.0%} of net revenue."))
    else:
        ins.append(("🧸", "Top product", f"<b>{pr.index[0]}</b> leads filtered items (net revenue is $0 after refunds)."))
    chv = s.groupby("channel").agg(se=("sessions", "sum"), o=("orders", "sum"))
    if len(chv) and chv.se.sum():
        chv["cv"] = chv.o / chv.se
        ins.append(("📣", "Best converting channel", f"<b>{chv.cv.idxmax()}</b> turns {chv.cv.max():.1%} of sessions "
                                                      f"into orders (all channels: {chv.o.sum() / chv.se.sum():.1%})."))
    if len(MF) >= 13 and MF.net.iloc[-13]:
        yoy = MF.net.iloc[-1] / MF.net.iloc[-13] - 1
        ins.append(("📈", "Year over year", f"{pd.Timestamp(MF.month.iloc[-1]):%b %Y} is "
                                            f"<b>{'up' if yoy >= 0 else 'down'} {abs(yoy):.0%}</b> on the same month a year earlier."))
    else:
        rr = f.assign(r=f.status.eq("Refunded")).groupby("product").r.mean().sort_values(ascending=False)
        ins.append(("↩️", "Refund watch", f"<b>{rr.index[0]}</b> has the highest refund rate at {rr.iloc[0]:.1%}."))
    st.markdown('<div class="igrid">' + "".join(
        f'<div class="ins"><div class="e">{e}</div><div class="a">{a}</div><div class="b">{b}</div></div>'
        for e, a, b in ins[:4]) + "</div>", unsafe_allow_html=True)

    section("Trend", "Revenue and orders over time",
            "Bars are net revenue, the line is orders. Add a moving average or a simple forecast.")
    o1, o2, o3 = st.columns([1, 1, 2.2])
    show_ma = o1.toggle("3-month moving average", value=True)
    show_fc = o2.toggle("Forecast next 3 months", value=True)
    fig = go.Figure()
    fig.add_bar(x=M.month, y=M.net, name="Net revenue", marker_color=TEAL, opacity=0.88,
                hovertemplate="%{x|%b %Y}<br>$%{y:,.0f}<extra></extra>")
    fig.add_scatter(x=M.month, y=M.orders, name="Orders", yaxis="y2", mode="lines+markers",
                    line=dict(color=AMBER, width=3, shape="spline"), marker=dict(size=6))
    if show_ma and len(MF) >= 3:
        fig.add_scatter(x=MF.month, y=MF.net.rolling(3).mean(), name="3-mo average", mode="lines",
                        line=dict(color=SKY if DARK else NAVY, width=2, dash="dot"))
    if show_fc and len(MF) >= 6:
        hist = MF.tail(12)
        x = np.arange(len(hist))
        slope, icpt = np.polyfit(x, hist.net.values, 1)
        sd = float(np.std(hist.net.values - (slope * x + icpt)))
        fy = slope * np.arange(len(hist), len(hist) + 3) + icpt
        fmonths = [pd.Timestamp(MF.month.iloc[-1]) + pd.DateOffset(months=i) for i in (1, 2, 3)]
        fig.add_scatter(x=fmonths + fmonths[::-1], y=list(fy + 1.96 * sd) + list((fy - 1.96 * sd)[::-1]),
                        fill="toself", fillcolor="rgba(233,162,59,.16)", line=dict(width=0), name="Likely range", mode="lines",
                        hoverinfo="skip")
        fig.add_scatter(x=[MF.month.iloc[-1]] + fmonths, y=[float(MF.net.iloc[-1])] + list(fy), name="Forecast",
                        mode="lines+markers", line=dict(color=AMBER, width=2.5, dash="dash"),
                        marker=dict(symbol="diamond", size=8), hovertemplate="%{x|%b %Y}<br>$%{y:,.0f}<extra>forecast</extra>")
        o3.caption(f"Forecast: a straight line through the last {len(hist)} full months. Next month ≈ **{money(fy[0])}**, "
                   f"then {money(fy[1])} and {money(fy[2])}. A guide, not a promise.")
    fig.update_layout(yaxis=dict(title="Net revenue", tickprefix="$"),
                      yaxis2=dict(title="Orders", overlaying="y", side="right", showgrid=False, rangemode="tozero"),
                      bargap=0.18)
    chart(style(fig, 420))

    a, b = st.columns([1.2, 1])
    with a:
        section("Target", "Revenue target tracker", "Pick a year and a goal; the gauge shows how far that year got.")
        t1, t2 = st.columns(2)
        ty = t1.selectbox("Year", YEARS[::-1], key="target_year")
        # default goal: the same stretch of the year before, plus 25%
        same = data.year == ty - 1
        if ty == LAST.year:
            same &= pd.to_datetime(data.date_day).dt.dayofyear <= pd.Timestamp(LAST).dayofyear
        prev_year = float(data.loc[same, "net"].sum())
        default_target = float(max(round(prev_year * 1.25 / 10_000) * 10_000, 10_000) if prev_year else 500_000)
        target = t2.number_input("Target net revenue ($)", min_value=10_000.0, value=default_target, step=10_000.0,
                                 format="%.0f", key=f"target_{ty}")
        got = float(data.loc[data.year == ty, "net"].sum())
        fig = go.Figure(go.Indicator(
            mode="gauge+number+delta", value=got,
            number=dict(prefix="$", valueformat=",.0f", font=dict(size=34, color=T["text"])),
            delta=dict(reference=target, valueformat=",.0f", prefix="$"),
            gauge=dict(axis=dict(range=[0, max(target, got) * 1.1], tickprefix="$", tickformat=".2s", tickcolor=T["muted"]),
                       bar=dict(color=TEAL, thickness=0.32), bgcolor=T["grid"], borderwidth=0,
                       steps=[dict(range=[0, target], color=T["soft"])],
                       threshold=dict(line=dict(color=AMBER, width=4), thickness=0.85, value=target))))
        chart(style(fig, 280))
        st.caption(f"{ty}: {money(got)} of {money(target)} ({got / target:.0%}). Suggested goal: the same "
                   f"part of {ty - 1} plus 25%."
                   + (f" The data for {ty} stops on {LAST:%d %b}." if ty == LAST.year else "")
                   + " Counts every product, device and channel.")
    with b:
        section("Mix", "Where the money comes from", "Inner ring: channel. Outer ring: product. Click to zoom.")
        sb = f.groupby(["channel", "product"]).net.sum().reset_index()
        if sb.net.sum() <= 0:
            st.info("No positive net revenue in the current filters.")
        else:
            fig = px.sunburst(sb, path=["channel", "product"], values="net", color="channel", color_discrete_sequence=SERIES)
            fig.update_traces(hovertemplate="%{label}<br>$%{value:,.0f}<extra></extra>", insidetextorientation="radial")
            chart(style(fig, 400))

# ======================= Products =======================
with T_PROD:
    section("Products", "How each toy performs", "Share, refunds and margin per product, and how the mix moved.")
    pt = f.assign(refunded=f.status.eq("Refunded")).groupby("product").agg(
        items=("net", "size"), orders=("order_id", "nunique"), net=("net", "sum"), gross=("gross", "sum"),
        margin=("margin", "sum"), refunded=("refunded", "sum"), first_sale=("date_day", "min")).reset_index()
    pt["share"] = (pt.net / pt.net.sum()).fillna(0.0) if pt.net.sum() > 0 else 0.0
    pt["refund_rate"] = pt.refunded / pt["items"]
    pt["margin_pct"] = np.where(pt.gross > 0, pt.margin / pt.gross, 0.0)
    pt = pt.sort_values("net", ascending=False)
    st.dataframe(pt[["product", "first_sale", "orders", "items", "net", "share", "margin_pct", "refund_rate"]],
                 hide_index=True, width="stretch",
                 column_config={
                     "product": st.column_config.TextColumn("Product", width="large"),
                     "first_sale": st.column_config.DateColumn("First sale", format="DD MMM YYYY"),
                     "orders": st.column_config.NumberColumn("Orders", format="%d"),
                     "items": st.column_config.NumberColumn("Items", format="%d"),
                     "net": st.column_config.NumberColumn("Net revenue", format="$%.0f"),
                     "share": st.column_config.ProgressColumn("Share of revenue", format="percent", min_value=0, max_value=1),
                     "margin_pct": st.column_config.NumberColumn("Margin %", format="percent"),
                     "refund_rate": st.column_config.ProgressColumn(
                         "Refund rate", format="percent", min_value=0, max_value=float(max(pt.refund_rate.max(), 0.01))),
                 })
    a, b = st.columns([1.5, 1])
    with a:
        mix = f.assign(month=pd.to_datetime(f.date_day).dt.to_period("M").dt.to_timestamp()) \
               .groupby(["month", "product"]).net.sum().reset_index()
        if mix.net.sum() <= 0:
            st.info("No positive net revenue to plot product mix.")
        else:
            fig = px.area(mix, x="month", y="net", color="product", groupnorm="percent", color_discrete_sequence=SERIES)
            fig.update_layout(yaxis_title="Share of net revenue", xaxis_title="", yaxis_ticksuffix="%")
            chart(style(fig, 380, "Product mix over time"))
    with b:
        fig = px.bar(pt.sort_values("refund_rate"), x="refund_rate", y="product", orientation="h",
                     text_auto=".1%", color_discrete_sequence=[CORAL])
        fig.update_layout(xaxis_tickformat=".0%", yaxis_title="", xaxis_title="Items refunded")
        chart(style(fig, 380, "Refund rate by product"))

    section("Bundles", "Products bought together", "Orders with two items: which product was paired with which.")
    filtered_sizes = f.groupby("order_id").order_id.transform("size")
    multi = f[(f["order_size"] == 2) & (filtered_sizes == 2)]
    if multi.empty:
        st.info("No two-item orders in the current filters.")
    else:
        pairs = multi.sort_values(["order_id", "product"]).groupby("order_id")["product"].agg(list)
        pc = pd.DataFrame(pairs.tolist(), columns=["a", "b"]).value_counts().reset_index(name="orders")
        mat = pc.pivot_table(index="a", columns="b", values="orders", aggfunc="sum").fillna(0)
        a, b = st.columns([1.4, 1])
        with a:
            fig = px.imshow(mat, text_auto=True, aspect="auto", color_continuous_scale=[[0, T["soft"]], [1, TEAL]])
            fig.update_layout(xaxis_title="", yaxis_title="", coloraxis_showscale=False)
            chart(style(fig, 360, "Two-item orders by product pair"))
        with b:
            n_orders = f.order_id.nunique()
            m_orders = multi.order_id.nunique()
            st.metric("Orders with two items", f"{m_orders:,}", f"{m_orders / n_orders:.1%} of orders", delta_color="off")
            topp = pc.sort_values("orders", ascending=False).iloc[0]
            st.metric("Most common pair", f"{int(topp.orders):,} orders", f"{topp.a} + {topp.b}", delta_color="off")
            aov_multi = multi.groupby("order_id").gross.sum().mean()
            single = f[f["order_size"] == 1]
            aov_single = single.groupby("order_id").gross.sum().mean() if not single.empty else float("nan")
            single_txt = f"one item: ${aov_single:,.2f}" if pd.notna(aov_single) else "one item: n/a"
            st.metric("Order value with two items", f"${aov_multi:,.2f}", single_txt,
                      delta_color="off")

# ======================= Channels =======================
with T_CHAN:
    section("Channels", "From visit to order", "Sessions follow the date and channel filters only, since a session "
            "has no product or device in this data.")
    if s.empty:
        st.info("No sessions match the current filters.")
    else:
        sc = s.groupby("channel").agg(sessions=("sessions", "sum"), orders=("orders", "sum"),
                                      revenue=("revenue", "sum")).reset_index()
        a, b = st.columns([1, 1.3])
        with a:
            tot = sc.sum(numeric_only=True)
            o_in = f.order_id.nunique()
            o_ref = f.loc[f.status == "Refunded", "order_id"].nunique()
            fig = go.Figure(go.Funnel(
                y=["Sessions", "Orders", "Orders with no refund"], x=[tot.sessions, tot.orders, max(tot.orders - o_ref, 0)],
                textinfo="value+percent initial", marker=dict(color=[SKY, TEAL, AMBER]),
                connector=dict(line=dict(color=T["line"]))))
            chart(style(fig, 380, "Funnel"))
            st.caption(f"Orders in the funnel count every product and device; {o_in:,} of them match all your filters.")
        with b:
            sc["conversion"] = sc.orders / sc.sessions
            sc["rev_per_session"] = sc.revenue / sc.sessions
            fig = px.scatter(sc, x="conversion", y="rev_per_session", size="sessions", color="channel", text="channel",
                             size_max=64, color_discrete_sequence=SERIES,
                             hover_data={"sessions": ":,", "orders": ":,", "revenue": ":$,.0f"})
            fig.update_traces(textposition="top center")
            fig.update_layout(xaxis_tickformat=".1%", yaxis_tickprefix="$", xaxis_title="Conversion (orders / sessions)",
                              yaxis_title="Revenue per session", showlegend=False)
            chart(style(fig, 380, "Channels: size, conversion and value per visit"))

        src = s.groupby(["channel", "source"]).agg(sessions=("sessions", "sum"), orders=("orders", "sum"),
                                                   revenue=("revenue", "sum")).reset_index()
        src["conversion"] = src.orders / src.sessions
        src["rev_per_session"] = src.revenue / src.sessions
        st.dataframe(src.sort_values("revenue", ascending=False), hide_index=True, width="stretch", column_config={
            "channel": "Channel", "source": "Source",
            "sessions": st.column_config.NumberColumn("Sessions", format="%d"),
            "orders": st.column_config.NumberColumn("Orders", format="%d"),
            "revenue": st.column_config.NumberColumn("Order revenue", format="$%.0f"),
            "conversion": st.column_config.ProgressColumn("Conversion", format="percent", min_value=0,
                                                          max_value=float(max(src.conversion.max(), 0.01))),
            "rev_per_session": st.column_config.NumberColumn("Revenue / session", format="$%.2f")})

        a, b = st.columns([1.4, 1])
        with a:
            cm = s.assign(month=pd.to_datetime(s.day).dt.to_period("M").dt.to_timestamp()) \
                  .groupby(["month", "channel"]).agg(se=("sessions", "sum"), o=("orders", "sum")).reset_index()
            cm["conversion"] = cm.o / cm.se
            fig = px.line(cm, x="month", y="conversion", color="channel", color_discrete_sequence=SERIES)
            fig.update_layout(yaxis_tickformat=".1%", xaxis_title="", yaxis_title="Conversion")
            chart(style(fig, 360, "Conversion by channel, month by month"))
        with b:
            cd = f.pivot_table(index="channel", columns="device", values="net", aggfunc="sum").fillna(0)
            fig = px.imshow(cd, text_auto="$.3s", aspect="auto", color_continuous_scale=[[0, T["soft"]], [1, SKY]])
            fig.update_layout(coloraxis_showscale=False, xaxis_title="", yaxis_title="")
            chart(style(fig, 360, "Net revenue: channel × device"))

# ======================= Funnel & A/B =======================
SOURCE_CHANNEL = {"gsearch": "Paid Search", "bsearch": "Paid Search", "socialbook": "Paid Social",
                  "organic": "Organic Search", "direct": "Direct"}
STEPS = [("sessions", "Landed"), ("reached_products", "Products page"), ("reached_product_page", "A product"),
         ("reached_cart", "Cart"), ("reached_shipping", "Shipping"), ("reached_billing", "Billing"),
         ("orders", "Order placed")]


@st.cache_data(ttl=60)
def funnel_data(live):
    df = q("SELECT * FROM main_dwh.mart_funnel")
    df["session_date"] = pd.to_datetime(df["session_date"]).dt.date
    df["channel"] = df.traffic_source.map(SOURCE_CHANNEL).fillna("Unknown")
    return df


@st.cache_data(ttl=60)
def ab_data(live):
    return q("SELECT * FROM main_dwh.mart_ab_tests ORDER BY start_date, test_id, version")


@st.cache_data(ttl=60)
def basket_data(live):
    return q("SELECT * FROM main_dwh.mart_product_pairs ORDER BY confidence DESC")


with T_FUN:
    section("Funnel", "Where visitors drop off",
            "Every session followed page by page, from the landing page to the order. Uses the date, channel and "
            "device filters, plus the landing page picker below.")
    FD = funnel_data(LIVE)
    fd = FD[(FD.session_date >= d_from) & (FD.session_date <= d_to) & FD.channel.isin(pick["f_channel"])
            & FD.device_type.isin(pick["f_device"])]
    pages = sorted(fd.landing_page.unique().tolist())
    if st.session_state.get("_f_landing_opts") != pages:
        st.session_state["_f_landing_opts"] = pages
        st.session_state["f_landing"] = pages
    lp_pick = st.multiselect("Landing pages", pages, key="f_landing")
    fd = fd[fd.landing_page.isin(lp_pick or pages)]
    if fd.empty or fd.sessions.sum() == 0:
        st.info("No sessions in the current filters.")
    else:
        tot = fd[[c for c, _ in STEPS] + ["bounces"]].sum()
        vals = [int(tot[c]) for c, _ in STEPS]
        drops = [(STEPS[i][1], STEPS[i + 1][1], 1 - vals[i + 1] / vals[i] if vals[i] else 0) for i in range(len(vals) - 1)]
        worst = max(drops, key=lambda d: d[2])
        st.markdown('<div class="igrid">' + "".join(
            f'<div class="ins"><div class="e">{e}</div><div class="a">{a}</div><div class="b">{b}</div></div>' for e, a, b in [
                ("🚪", "Bounce rate", f"<b>{tot.bounces / tot.sessions:.1%}</b> of sessions saw one page and left."),
                ("🕳️", "Biggest drop", f"<b>{worst[2]:.0%}</b> of visitors stop between <b>{worst[0]}</b> and <b>{worst[1]}</b>."),
                ("🛒", "Cart to order", f"<b>{vals[6] / vals[3]:.1%}</b> of carts became an order." if vals[3] else "No carts."),
                ("🎯", "Session to order", f"<b>{vals[6] / vals[0]:.2%}</b> overall, from {vals[0]:,} sessions."),
            ]) + "</div>", unsafe_allow_html=True)
        a, b = st.columns([1.2, 1])
        with a:
            fig = go.Figure(go.Funnel(y=[l for _, l in STEPS], x=vals, textinfo="value+percent previous",
                                      marker=dict(color=[SKY, VIOLET, TEAL, AMBER, CORAL, OLIVE, TEAL]),
                                      connector=dict(line=dict(color=T["line"]))))
            chart(style(fig, 420, "Sessions at each step (and % of the step before)"))
        with b:
            by = fd.groupby("device_type")[[c for c, _ in STEPS]].sum()
            rate = pd.DataFrame({lbl: by[STEPS[i + 1][0]] / by[STEPS[i][0]].where(by[STEPS[i][0]] > 0)
                                 for i, (_, lbl) in enumerate(STEPS[1:])}).T.reset_index(names="step")
            rate = rate.melt(id_vars="step", var_name="device", value_name="rate")
            fig = px.bar(rate, x="rate", y="step", color="device", barmode="group", orientation="h",
                         color_discrete_sequence=[TEAL, AMBER])
            fig.update_layout(xaxis_tickformat=".0%", yaxis_title="", xaxis_title="Share that moved on to this step",
                              yaxis=dict(autorange="reversed"))
            chart(style(fig, 420, "Step by step: desktop against mobile"))
        lp = fd.groupby("landing_page")[["sessions", "bounces", "orders"]].sum()
        lp = lp[lp.sessions > 0].assign(bounce_rate=lambda x: x.bounces / x.sessions,
                                        conversion=lambda x: x.orders / x.sessions).reset_index()
        st.dataframe(lp.sort_values("sessions", ascending=False), hide_index=True, width="stretch", column_config={
            "landing_page": "Landing page", "sessions": st.column_config.NumberColumn("Sessions", format="%d"),
            "bounces": st.column_config.NumberColumn("Bounces", format="%d"),
            "orders": st.column_config.NumberColumn("Orders", format="%d"),
            "bounce_rate": st.column_config.ProgressColumn("Bounce rate", format="percent", min_value=0, max_value=1),
            "conversion": st.column_config.ProgressColumn("Conversion", format="percent", min_value=0,
                                                          max_value=float(max(lp.conversion.max(), 0.01)))})

    section("A/B tests", "Did the new pages win?",
            "The page tests the shop really ran, each over its own dates and traffic (these ignore the filters). "
            "A difference counts as real when the p-value is under 0.05, that is less than a 5% chance it is luck.")
    AB = ab_data(LIVE)
    for test_id, g in AB.groupby("test_id", sort=False):
        ctl, var = g[g.version == "control"], g[g.version == "variant"]
        if ctl.empty or var.empty:
            continue
        ctl, var = ctl.iloc[0], var.iloc[0]
        conv = insights.two_proportion_test(ctl.orders, ctl.sessions, var.orders, var.sessions)
        bnc = insights.two_proportion_test(ctl.bounces, ctl.sessions, var.bounces, var.sessions)
        st.markdown(f"**{ctl.test_name}** · {pd.Timestamp(ctl.start_date):%d %b %Y} to "
                    f"{pd.Timestamp(ctl.end_date):%d %b %Y} · {int(ctl.sessions + var.sessions):,} sessions")
        c1, c2, c3, c4 = st.columns([1, 1, 1, 1.5])
        c1.metric(f"Conversion on {ctl.page}", f"{conv['rate_a']:.2%}", f"{int(ctl.orders):,} orders", delta_color="off")
        c2.metric(f"Conversion on {var.page}", f"{conv['rate_b']:.2%}", f"{conv['lift']:+.0%} relative")
        c3.metric("p-value (conversion)", f"{conv['p_value']:.4f}" if conv["p_value"] >= 0.0001 else "< 0.0001",
                  "real difference" if conv["p_value"] < 0.05 else "could be luck",
                  delta_color="normal" if conv["p_value"] < 0.05 else "off")
        if ctl.page_kind == "landing":
            pb = bnc["p_value"]
            real = ("real, p < 0.0001" if pb < 0.0001 else f"real, p = {pb:.4f}") if pb < 0.05 else "could be luck"
            verdict = f"Bounce rate went from {bnc['rate_a']:.1%} to {bnc['rate_b']:.1%} ({real})."
        else:
            verdict = "Sessions are counted from the moment they reached a billing page."
        c4.markdown(f"<div class='ins'><div class='b'>The 95% range for the change in conversion is "
                    f"<b>{conv['ci_low'] * 100:+.2f}</b> to <b>{conv['ci_high'] * 100:+.2f}</b> percentage points. {verdict}</div></div>",
                    unsafe_allow_html=True)

    section("Basket", "What sells together",
            "Rules of the form \"orders with A also have B\", counted on orders placed since the shop allowed "
            "more than one product per order. Confidence: how often B comes with A. Lift: above 1 means more often "
            "than chance.")
    BK = basket_data(LIVE)
    if BK.empty:
        st.info("No multi-product orders yet.")
    else:
        short = {"The Original Mr. Fuzzy": "Mr. Fuzzy", "The Forever Love Bear": "Love Bear",
                 "The Birthday Sugar Panda": "Sugar Panda", "The Hudson River Mini bear": "Mini Bear"}
        BK = BK.assign(a=BK.product_a.map(short).fillna(BK.product_a), b=BK.product_b.map(short).fillna(BK.product_b))
        a, b = st.columns([1, 1.2])
        with a:
            mat = BK.pivot_table(index="a", columns="b", values="confidence")
            fig = px.imshow(mat, text_auto=".0%", aspect="auto", color_continuous_scale=[[0, T["soft"]], [1, VIOLET]],
                            labels=dict(x="…also has", y="Orders with", color="Confidence"))
            fig.update_layout(coloraxis_showscale=False)
            fig.update_xaxes(tickangle=0)
            chart(style(fig, 380, "Confidence, row → column"))
        with b:
            top = BK.iloc[0]
            st.markdown(f"<div class='ins'><div class='e'>💡</div><div class='a'>Strongest rule</div><div class='b'>"
                        f"<b>{top.confidence:.0%}</b> of orders with <b>{top.product_a}</b> also have "
                        f"<b>{top.product_b}</b> ({int(top.orders_together):,} orders since "
                        f"{pd.Timestamp(top.window_start):%b %Y}).</div></div>", unsafe_allow_html=True)
            st.dataframe(BK[["a", "b", "orders_together", "confidence", "lift"]],
                         hide_index=True, width="stretch", height=290, column_config={
                             "a": "Orders with", "b": "…also have",
                             "orders_together": st.column_config.NumberColumn("Orders", format="%d"),
                             "confidence": st.column_config.ProgressColumn("Confidence", format="percent",
                                                                           min_value=0, max_value=1),
                             "lift": st.column_config.NumberColumn("Lift", format="%.2f")})

# ======================= Customers =======================
with T_CUST:
    section("Customers", "Who buys, and who comes back",
            "RFM from the dbt model mart_customer_rfm: recency, frequency and money per customer, scored 1 to 5. "
            "This tab shows every customer; the sidebar filters don't apply here.")
    rfm = q("SELECT * FROM main_dwh.mart_customer_rfm")
    n_cust = len(rfm)
    repeat = rfm.is_repeat.mean()
    c = st.columns(4)
    c[0].metric("Customers", f"{n_cust:,}")
    c[1].metric("Came back to buy again", f"{repeat:.1%}", f"{int(rfm.is_repeat.sum()):,} customers", delta_color="off")
    c[2].metric("Revenue per customer", f"${rfm.net_revenue_usd.mean():,.2f}")
    c[3].metric("Orders per customer", f"{rfm.orders.mean():.3f}")

    seg_order = ["Champions", "Loyal", "Promising big spenders", "New customers", "Needs attention",
                 "Big spenders at risk", "Hibernating"]
    seg = rfm.groupby("segment").agg(customers=("user_id", "size"), revenue=("net_revenue_usd", "sum"),
                                     recency=("recency_days", "mean")).reindex(seg_order).dropna().reset_index()
    a, b = st.columns([1.3, 1])
    with a:
        fig = px.bar(seg.sort_values("customers"), x="customers", y="segment", orientation="h", text_auto=",",
                     color="segment", color_discrete_sequence=SERIES + [NAVY if not DARK else "#64748B"],
                     hover_data={"revenue": ":$,.0f", "recency": ":.0f", "segment": False})
        fig.update_layout(showlegend=False, yaxis_title="", xaxis_title="Customers")
        chart(style(fig, 380, "Customer segments"))
    with b:
        fig = px.treemap(seg, path=["segment"], values="revenue", color="segment",
                         color_discrete_sequence=SERIES + ["#64748B"])
        fig.update_traces(texttemplate="%{label}<br>$%{value:,.0f}", hovertemplate="%{label}<br>$%{value:,.0f}<extra></extra>")
        chart(style(fig, 380, "Revenue by segment"))
    st.caption("Champions and Loyal bought two or more times (Champions recently). Promising big spenders and New "
               "customers bought once, recently. Needs attention is in the middle. Big spenders at risk and "
               "Hibernating have not bought for a long time.")

    a, b = st.columns(2)
    with a:
        grid = rfm.pivot_table(index="r_score", columns="m_score", values="user_id", aggfunc="count").fillna(0)
        grid = grid.reindex(index=[5, 4, 3, 2, 1], columns=[1, 2, 3, 4, 5], fill_value=0)
        fig = px.imshow(grid, text_auto=",", aspect="auto", labels=dict(x="Money score", y="Recency score", color="Customers"),
                        color_continuous_scale=[[0, T["soft"]], [0.5, TEAL], [1, VIOLET]])
        fig.update_layout(coloraxis_showscale=False)
        chart(style(fig, 360, "Recency × money (customers)"))
    with b:
        fp = rfm.groupby("first_product").agg(customers=("user_id", "size"), repeat=("is_repeat", "mean")).reset_index()
        fig = px.bar(fp.sort_values("repeat"), x="repeat", y="first_product", orientation="h", text_auto=".1%",
                     color_discrete_sequence=[AMBER])
        fig.update_layout(xaxis_tickformat=".1%", yaxis_title="", xaxis_title="Came back to buy again")
        chart(style(fig, 360, "Repeat rate by first product bought"))

    a, b = st.columns([1.2, 1])
    with a:
        fig = px.histogram(rfm, x="recency_days", nbins=40, color_discrete_sequence=[SKY])
        fig.update_layout(xaxis_title="Days since the last order (to 19 Mar 2015)", yaxis_title="Customers", bargap=0.05)
        chart(style(fig, 320, "How recently customers bought"))
    with b:
        st.markdown("##### Top 10 customers by net revenue")
        st.dataframe(rfm.sort_values("net_revenue_usd", ascending=False).head(10)[
            ["user_id", "orders", "items", "net_revenue_usd", "last_order_date", "segment"]],
            hide_index=True, width="stretch", column_config={
                "user_id": st.column_config.NumberColumn("Customer", format="%d"),
                "net_revenue_usd": st.column_config.NumberColumn("Net revenue", format="$%.2f"),
                "last_order_date": st.column_config.DateColumn("Last order", format="DD MMM YYYY"),
                "orders": "Orders", "items": "Items", "segment": "Segment"})

# ======================= Ask your data =======================
@st.cache_resource
def ask_snapshot_connection():
    """Online: the snapshot copied into memory, then file access off and settings locked."""
    con = duckdb.connect()
    for f in SNAPSHOT.glob("*.parquet"):
        schema, table = f.stem.split(".", 1)
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        con.execute(f"CREATE TABLE {schema}.{table} AS SELECT * FROM read_parquet('{f.as_posix()}')")
    con.execute("SET enable_external_access = false")
    con.execute("SET lock_configuration = true")
    return con


def ask_run(sql):
    """Run checked SQL. On the laptop the warehouse is opened read-only for this one query and closed
    again, so Airflow can keep loading; file access is off and settings are locked either way."""
    if not LIVE:
        with ask_snapshot_connection().cursor() as cur:
            return cur.sql(ask.limited(sql)).df()
    try:
        con = duckdb.connect(DB, read_only=True)
    except duckdb.IOException:  # a load is writing right now
        with ask_snapshot_connection().cursor() as cur:
            return cur.sql(ask.limited(sql)).df()
    try:
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
        return con.sql(ask.limited(sql)).df()
    finally:
        con.close()


def gemini_settings():
    try:
        g = st.secrets["gemini"]
        return str(g["api_key"]), str(g.get("model", "gemini-2.5-flash"))
    except Exception:
        return None, None


def show_answer(sql, title):
    ok, why = ask.validate(sql)
    with st.expander("The SQL that ran", expanded=False):
        st.code(sql, language="sql")
    if not ok:
        st.error(f"This query was blocked: {why}.")
        return
    try:
        df = ask_run(sql)
    except Exception as e:
        st.error(f"The query did not run: {str(e).splitlines()[0][:200]}")
        return
    if df.empty:
        st.info("No rows.")
        return
    num = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c]) and df[c].dtype != bool]
    cat = [c for c in df.columns if c not in num]
    # chart the column that answers the question: a rate or average first, then money, then the last number
    for word in ("pct", "rate", "avg", "average", "revenue", "value", "usd"):
        hit = [c for c in num if word in c.lower() and c != (num[0] if not cat else None)]
        if hit:
            num = hit + [c for c in num if c not in hit]
            break
    if len(df) > 1 and num and cat and len(df) <= 60:
        x = cat[0]
        if str(df[x].iloc[0])[:2] in ("19", "20") and len(str(df[x].iloc[0])) >= 4:
            fig = px.line(df, x=x, y=num[0], markers=True, color_discrete_sequence=[TEAL])
        else:
            fig = px.bar(df, x=x, y=num[0], text_auto=".3s", color_discrete_sequence=[TEAL])
        chart(style(fig, 340, title))
    elif len(df) > 1 and len(num) >= 2 and not cat and len(df) <= 60:
        y = next(c for c in num if c != df.columns[0])
        fig = px.bar(df, x=df.columns[0], y=y, text_auto=".3s", color_discrete_sequence=[TEAL])
        fig.update_xaxes(type="category")
        chart(style(fig, 340, title))
    st.dataframe(df, hide_index=True, width="stretch")


with T_ASK:
    section("Ask", "Ask your data", "Type a question in English or Arabic. It becomes one read-only SQL query on the "
            "warehouse: SELECT only, known tables only, no file access, 1,000 rows at most.")
    key, model = gemini_settings()
    question = st.text_input("Your question", placeholder="e.g. Which channel had the best conversion in 2014? · "
                             "أنهي قناة كان عندها أعلى نسبة تحويل في 2014؟", label_visibility="collapsed")
    go_btn = st.button("Ask  →", type="primary", disabled=not question)
    if question and go_btn:
        if not key:
            st.warning("No AI key is set for this app yet, so free questions are off. Pick a ready-made question "
                       "below, or add a free Gemini key to the app's secrets as [gemini] api_key.")
        else:
            with st.spinner("Writing the SQL…"):
                try:
                    sql = ask.clean(ask.gemini_sql(question, key, model))
                except Exception as e:
                    sql = None
                    st.error(f"The AI service did not answer ({type(e).__name__}). Try again, or pick a question below.")
            if sql:
                show_answer(sql, question)
    st.markdown("##### Ready-made questions")
    labels = [f"{en} · {ar}" for en, ar, _ in ask.PRESETS]
    choice = st.selectbox("Pick one", labels, index=None, placeholder="Choose a question…", label_visibility="collapsed")
    if choice:
        en, ar, sql = ask.PRESETS[labels.index(choice)]
        show_answer(ask.clean(sql), en)
    st.caption(("AI: Google Gemini (" + model + ")") if key else "AI: off (no key). Ready-made questions still work.")

# ======================= Time patterns =======================
with T_TIME:
    section("When", "When people buy", "Order times use the store's own clock.")
    a, b = st.columns([1.6, 1])
    with a:
        hm = f.groupby(["weekday", "hour"]).order_id.nunique().unstack(fill_value=0)
        hm = hm.reindex(index=range(7), columns=range(24), fill_value=0)
        hm.index = WEEKDAYS
        fig = px.imshow(hm, aspect="auto", color_continuous_scale=[[0, T["soft"]], [0.5, TEAL], [1, AMBER]],
                        labels=dict(x="Hour of day", y="", color="Orders"))
        fig.update_xaxes(dtick=2)
        chart(style(fig, 360, "Orders by weekday and hour"))
    with b:
        hr = f.groupby("hour").order_id.nunique().reindex(range(24), fill_value=0).reset_index(name="orders")
        peak = int(hr.loc[hr.orders.idxmax(), "hour"])
        fig = px.bar(hr, x="hour", y="orders", color_discrete_sequence=[TEAL])
        fig.add_vline(x=peak, line_dash="dot", line_color=AMBER)
        fig.update_layout(xaxis_title="Hour", yaxis_title="Orders", xaxis_dtick=3)
        chart(style(fig, 360, f"Busiest hour: {peak}:00–{peak + 1}:00"))

    wd = f.groupby("weekday").agg(orders=("order_id", "nunique"), net=("net", "sum")).reindex(range(7), fill_value=0)
    wd.index = WEEKDAYS
    a, b = st.columns([1, 1.6])
    with a:
        fig = px.bar(wd.reset_index(names="day"), x="day", y="net", color_discrete_sequence=[SKY], text_auto="$.3s")
        fig.update_traces(textangle=0, textposition="outside", cliponaxis=False)
        fig.update_layout(xaxis_title="", yaxis_title="Net revenue", yaxis_tickprefix="$")
        chart(style(fig, 360, "Revenue by weekday"))
    with b:
        cy = st.selectbox("Calendar year", sorted(f.year.unique().tolist())[::-1], key="cal_year")
        dd = f[f.year == cy].groupby("date_day").net.sum()
        start = pd.Timestamp(f"{cy}-01-01")
        cal = pd.DataFrame({"day": pd.date_range(start, f"{cy}-12-31")})
        cal["net"] = cal.day.dt.date.map(dd).fillna(0)
        cal["week"] = ((cal.day - start).dt.days + start.dayofweek) // 7
        cal["wd"] = cal.day.dt.dayofweek
        grid = cal.pivot(index="wd", columns="week", values="net")
        txt = cal.assign(lbl=cal.day.dt.strftime("%a %d %b")).pivot(index="wd", columns="week", values="lbl")
        fig = go.Figure(go.Heatmap(z=grid.values, x=grid.columns, y=WEEKDAYS, text=txt.values, xgap=2, ygap=2,
                                   colorscale=[[0, T["grid"]], [0.01, "#1C3B44" if DARK else "#CDEBE5"], [1, TEAL]],
                                   hovertemplate="%{text}<br>$%{z:,.0f}<extra></extra>", showscale=False))
        fig.update_layout(xaxis=dict(showticklabels=False, showgrid=False), yaxis=dict(autorange="reversed", showgrid=False))
        chart(style(fig, 270, f"Daily net revenue, {cy}"))

    section("Forecast", "The next 30 days",
            "Each day is forecast twice and the two are averaged: the same weekday a year earlier, grown by how much "
            "the last 8 weeks grew on a year before, and the average of that weekday over the last 8 weeks. "
            "Uses all orders, not the filters. The band holds 90% of the days in twelve backtests.")
    full = data.groupby("date_day").net.sum()
    full.index = pd.to_datetime(full.index)
    full = full.asfreq("D", fill_value=0.0).iloc[:-1]  # the newest day is still filling up
    if len(full) > 56 + 364 + 30:
        fc, err, worst = insights.fit_forecast(full, 30)
        hist = full.iloc[-120:]
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=list(fc.day) + list(fc.day)[::-1], y=list(fc.high) + list(fc.low)[::-1],
                                 fill="toself", fillcolor="rgba(34,211,238,.15)" if DARK else "rgba(15,118,110,.12)",
                                 line=dict(width=0), hoverinfo="skip", name="90% band"))
        fig.add_trace(go.Scatter(x=hist.index, y=hist.values, name="Actual", line=dict(color=SKY, width=1.6)))
        fig.add_trace(go.Scatter(x=fc.day, y=fc.forecast, name="Forecast", line=dict(color=TEAL, width=2.4, dash="dot")))
        fig.update_layout(yaxis_tickprefix="$", xaxis_title="", yaxis_title="Net revenue per day")
        a, b = st.columns([2.2, 1])
        with a:
            chart(style(fig, 380, "Daily net revenue: last 4 months and the next 30 days"))
        with b:
            st.metric("Forecast, next 30 days", money(fc.forecast.sum()),
                      f"last 30 days: {money(full.iloc[-30:].sum())}", delta_color="off")
            st.metric("Backtest error of the 30-day total", f"{err:.1%}", f"worst of 12: {worst:.1%}", delta_color="off")
            st.caption(f"Forecast from {fc.day.iloc[0]:%d %b %Y} to {fc.day.iloc[-1]:%d %b %Y}.")
    else:
        st.info("The forecast needs more than a year of daily data.")

# ======================= Compare =======================
with T_CMP:
    section("Compare", "Two years side by side",
            "Uses the product, device, channel and status filters; the years come from the pickers below.")
    c1, c2, c3 = st.columns([1, 1, 1.6])
    ya = c1.selectbox("Year A", YEARS[::-1], index=0, key="cmp_a")
    yb = c2.selectbox("Year B", YEARS[::-1], index=min(1, len(YEARS) - 1), key="cmp_b")
    c3.markdown("<div style='height:30px'></div>", unsafe_allow_html=True)
    same_window = c3.toggle(f"Same days only (1 Jan – {LAST:%d %b} in both years)", value=True,
                            help="The last year in the data is not complete, so this compares like with like.")
    fa = apply_filters(data, date(ya, 1, 1), date(ya, 12, 31))
    fb = apply_filters(data, date(yb, 1, 1), date(yb, 12, 31))
    if same_window and LAST.year in (ya, yb):
        cut = (LAST.month, LAST.day)
        fa = fa[[(d.month, d.day) <= cut for d in fa.date_day]]
        fb = fb[[(d.month, d.day) <= cut for d in fb.date_day]]
    ka, kb = kpis(fa), kpis(fb)
    rows = [("Net revenue", "net", money), ("Orders", "orders", lambda v: f"{v:,}"),
            ("Items sold", "items", lambda v: f"{v:,}"), ("Avg order value", "aov", lambda v: f"${v:,.2f}"),
            ("Gross margin", "margin", money), ("Margin %", "margin_pct", lambda v: f"{v:.1%}"),
            ("Refund rate", "refund_rate", lambda v: f"{v:.1%}"), ("Items / order", "ipo", lambda v: f"{v:.2f}")]
    grid = st.columns(4)
    for i, (lab, key, fmt) in enumerate(rows):
        va, vb = ka[key], kb[key]
        d = (va - vb) / abs(vb) if vb else 0
        good = (d >= 0) if key != "refund_rate" else (d <= 0)
        grid[i % 4].markdown(f"""<div class="cmp"><div class="h">{lab}</div><div class="row"><span class="a">{fmt(va)}</span>
        <span class="{'up' if good else 'down'}">{'▲' if d >= 0 else '▼'} {abs(d):.0%}</span></div>
        <div class="bb">{yb}: {fmt(vb)}</div></div><div style="height:12px"></div>""", unsafe_allow_html=True)
    parts = [monthly(x).assign(period=str(y)) for x, y in ((fa, ya), (fb, yb)) if len(x)]
    if parts:
        both = pd.concat(parts)
        both["m"] = pd.to_datetime(both.month).dt.strftime("%b")
        both["mn"] = pd.to_datetime(both.month).dt.month
        both = both.sort_values("mn")
        metric = st.radio("Metric", ["net", "orders", "aov", "refund_rate"], horizontal=True,
                          format_func={"net": "Net revenue", "orders": "Orders", "aov": "Avg order value",
                                       "refund_rate": "Refund rate"}.get)
        fig = px.bar(both, x="m", y=metric, color="period", barmode="group",
                     color_discrete_map={str(ya): TEAL, str(yb): AMBER})
        fig.update_layout(xaxis_title="", yaxis_title="")
        if metric in ("net", "aov"):
            fig.update_layout(yaxis_tickprefix="$")
        if metric == "refund_rate":
            fig.update_layout(yaxis_tickformat=".1%")
        chart(style(fig, 380, f"{ya} vs {yb}, month by month"))

# ======================= Explorer =======================
with T_EXP:
    section("Explorer", "Look inside the data", "Search the filtered order items, or open a single order.")
    e1, e2, e3 = st.columns([1.3, 1, 1])
    term = e1.text_input("Search product, channel, source or device", placeholder="e.g. panda, mobile, bsearch")
    sort_by = e2.selectbox("Sort by", ["Newest first", "Highest net", "Highest refund"])
    lim = e3.selectbox("Rows to show", [100, 500, 2000, 10000], index=1)
    ex = f.drop(columns=["order_time_key", "weekday", "year"])
    if term:
        t = term.lower()
        ex = ex[ex[["product", "channel", "source", "device"]].apply(
            lambda c: c.str.lower().str.contains(t, na=False, regex=False)).any(axis=1)]
    ex = ex.sort_values({"Newest first": "date_day", "Highest net": "net", "Highest refund": "refund"}[sort_by],
                        ascending=False)
    st.caption(f"{len(ex):,} matching order items · showing {min(lim, len(ex)):,}")
    st.dataframe(ex.head(lim), hide_index=True, width="stretch", height=420, column_config={
        "order_id": st.column_config.NumberColumn("Order", format="%d"),
        "date_day": st.column_config.DateColumn("Date", format="DD MMM YYYY"),
        "product": "Product", "device": "Device", "channel": "Channel", "source": "Source", "status": "Status",
        "hour": st.column_config.NumberColumn("Hour", format="%d:00"),
        "gross": st.column_config.NumberColumn("Price", format="$%.2f"),
        "refund": st.column_config.NumberColumn("Refund", format="$%.2f"),
        "net": st.column_config.NumberColumn("Net", format="$%.2f"),
        "margin": st.column_config.NumberColumn("Margin", format="$%.2f")})
    st.download_button("⬇  Download these rows (CSV)", ex.to_csv(index=False), file_name="explorer_rows.csv",
                       mime="text/csv")

    section("Order", "Open one order")
    oid = st.number_input("Order id", min_value=int(data.order_id.min()), max_value=int(data.order_id.max()),
                          value=int(data.order_id.max()), step=1)
    one = data[data.order_id == oid]
    if one.empty:
        st.info("No order with that id.")
    else:
        r = one.iloc[0]
        tk = int(r.order_time_key) if pd.notna(r.order_time_key) else 0
        lines = "".join(
            f"<li>{x.product} · ${x.gross:,.2f}"
            + (f" · <b style='color:{CORAL}'>refunded ${x.refund:,.2f}</b>" if x.refund else "") + "</li>"
            for x in one.itertuples())
        st.markdown(f"""<div class="order"><b>Order #{oid}</b> · {r.date_day:%A %d %B %Y} at {tk // 100:02d}:{tk % 100:02d}
        · {r.device} · {r.channel} ({r.source})<ul style="margin:8px 0 4px 0">{lines}</ul>
        Net <b>${one.net.sum():,.2f}</b> · margin ${one.margin.sum():,.2f}</div>""", unsafe_allow_html=True)

# ======================= Modeling =======================
with T_MOD:
    rows_in = q("SELECT table_name, SUM(rows_loaded) n FROM ops.load_log GROUP BY 1").set_index("table_name")["n"]
    n = lambda t: f"{int(rows_in.get(t, 0)):,}"
    rejected = int(q("SELECT COUNT(*) n FROM dq.rejected_records")["n"].iloc[0])
    layers = [
        ("Source files", "6 CSV exports", f"website_sessions {n('website_sessions')}, pageviews {n('website_pageviews')}, "
         f"orders {n('orders')}, items {n('order_items')}, refunds {n('order_item_refunds')}, products {n('products')}."),
        ("Kafka", "5 topics × 3 partitions", "The 2015 rows replayed as events, keyed by record id. The consumer writes "
         "batches to data/landing and commits offsets only after the file is safe."),
        ("Quality gate", "15 rule codes", f"5 rules fix a row and log it, 10 reject it into dq.rejected_records "
         f"({rejected:,} rejected so far). 300/300 planted problems caught in the regression test."),
        ("ODS", "6 tables in DuckDB", "Validated rows with lineage columns _run_id, _source_file and _loaded_at, "
         "a watermark per table and late parents held in ops.pending_records."),
        ("dbt staging", "6 views", "stg_* models clean names and types over the ODS tables, with not_null and unique tests."),
        ("dbt marts", "1 fact + 5 dims + RFM", "fact_order_items is incremental (delete+insert on order_item_id); "
         "dim_traffic and dim_device are append-only; mart_customer_rfm scores every customer; snap_products keeps "
         "product history (SCD Type 2)."),
        ("Serving", "This dashboard", "Streamlit + Plotly read the marts directly, or this Parquet snapshot online. "
         "Power BI reads the same model in Fabric. dbt source freshness and a health check alert on Telegram."),
    ]
    palette = dict(c1=TEAL, c2=AMBER, c3=SKY if DARK else NAVY, c4=VIOLET, c5=CORAL, glow=GLOW)
    theme_for_html = dict(T, card=("#0B1428" if DARK else T["card"]))
    components.html(build_html(theme_for_html, palette, layers), height=1580, scrolling=True)

# ======================= Pipeline =======================
with T_PIPE:
    section("Trust", "Pipeline health",
            "Every row that comes in is accounted for: loaded, rejected, a duplicate, or waiting.")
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
    c[2].metric("Unexplained row differences", int(rec), "✓ balanced" if int(rec) == 0 else "check",
                delta_color="off", help="rows in = loaded + rejected + duplicates + waiting")
    c[3].metric("Fact rows with a missing key", int(orphans), "✓ none" if int(orphans) == 0 else "check",
                delta_color="off")

    per = q("""SELECT table_name, SUM(rows_in) rows_in, SUM(rows_loaded) loaded, SUM(rows_rejected) rejected,
                      SUM(rows_already_loaded) dup, SUM(rows_pending) pending
               FROM ops.load_log GROUP BY 1 ORDER BY 2 DESC""").reset_index(drop=True)
    a, b = st.columns([1.5, 1])
    with a:
        tables = per.table_name.tolist()
        labels = [f"{t} ({int(n):,})" for t, n in zip(tables, per.rows_in)] + ["Loaded", "Rejected", "Duplicate / resent", "Waiting"]
        colors = [TEAL, CORAL, AMBER, SKY]
        link_col = ["rgba(31,122,112,.28)", "rgba(217,89,76,.35)", "rgba(233,162,59,.35)", "rgba(63,136,197,.35)"]
        src_, tgt, val, lc = [], [], [], []
        for i, row in per.iterrows():
            for j, k in enumerate(["loaded", "rejected", "dup", "pending"]):
                if row[k] and row[k] > 0:
                    src_.append(i); tgt.append(len(tables) + j); val.append(float(row[k])); lc.append(link_col[j])
        fig = go.Figure(go.Sankey(
            node=dict(label=labels, pad=14, thickness=16, line=dict(width=0),
                      color=["#3A4A6B" if DARK else NAVY] * len(tables) + colors),
            link=dict(source=src_, target=tgt, value=val, color=lc),
            textfont=dict(color=T["text"], size=12)))
        chart(style(fig, 400, "Where every incoming row went"))
    with b:
        st.markdown("##### Loads: initial and incremental")
        st.dataframe(log, width="stretch", hide_index=True)
        st.markdown("##### Watermark per table")
        st.dataframe(q("SELECT table_name, last_created_at, last_run_id FROM ops.watermark ORDER BY 1"),
                     width="stretch", hide_index=True)
    a, b = st.columns([1.3, 1])
    with a:
        st.markdown("##### Freshness: when each table last got rows")
        now = (datetime.now(timezone.utc).replace(tzinfo=None) if LIVE else
               pd.Timestamp(json.loads((SNAPSHOT / "snapshot.json").read_text())["taken_at"].replace(" UTC", "")).to_pydatetime()
               if (SNAPSHOT / "snapshot.json").exists() else datetime.now(timezone.utc).replace(tzinfo=None))
        fr = q("""SELECT table_name, MAX(logged_at) last_load, SUM(rows_loaded) rows_loaded
                  FROM ops.load_log GROUP BY 1 ORDER BY 1""")
        fr["hours_since"] = ((pd.Timestamp(now) - pd.to_datetime(fr.last_load)).dt.total_seconds() / 3600).round(1)
        fr["status"] = np.where(fr.table_name == "products", "· loaded once",
                                np.where(fr.hours_since <= 12, "✓ fresh", np.where(fr.hours_since <= 168, "! warn", "✗ stale")))
        st.dataframe(fr, hide_index=True, width="stretch", column_config={
            "table_name": "Table", "last_load": st.column_config.DatetimeColumn("Last load", format="DD MMM YYYY HH:mm"),
            "rows_loaded": st.column_config.NumberColumn("Rows loaded", format="%d"),
            "hours_since": st.column_config.NumberColumn("Hours since", format="%.1f"), "status": "Status"})
        st.caption("Same rule as dbt source freshness: warn after 12 hours, fail after 7 days. "
                   + ("Measured now." if LIVE else "Measured at the time the online snapshot was taken."))
    with b:
        st.markdown("##### Product history (SCD Type 2)")
        try:
            sp = q("SELECT product_id, product_name, dbt_valid_from, dbt_valid_to FROM main_snapshots.snap_products "
                   "ORDER BY product_id, dbt_valid_from")
            sp["current"] = sp.dbt_valid_to.isna()
            st.dataframe(sp, hide_index=True, width="stretch", column_config={
                "product_id": "Product", "product_name": "Name",
                "dbt_valid_from": st.column_config.DatetimeColumn("Valid from", format="DD MMM YYYY HH:mm"),
                "dbt_valid_to": st.column_config.DatetimeColumn("Valid to", format="DD MMM YYYY HH:mm"),
                "current": "Current"})
            st.caption("dbt snapshot snap_products: a rename closes the old row and opens a new one. "
                       "CI renames a product on every push and checks this.")
        except Exception:
            st.info("Run dbt snapshot to build the product history.")

    a, b = st.columns([1, 1.6])
    with a:
        st.markdown("##### Rejected rows by rule")
        rj = q("SELECT table_name, rule_code, COUNT(*) n FROM dq.rejected_records GROUP BY 1, 2 ORDER BY 3 DESC")
        if rj.empty:
            st.success("No rejected rows in the loads so far.")
        else:
            st.dataframe(rj, width="stretch", hide_index=True)
    with b:
        st.markdown("##### Last 10 loads")
        st.dataframe(q("SELECT * FROM ops.load_log ORDER BY logged_at DESC LIMIT 10"), width="stretch", hide_index=True)

st.markdown(f"""<div class="foot"><span>🧸 Toy Store Data Platform · DEPI Data Engineering track · {TEAM}</span>
<span>Data: {source_txt}</span></div>""", unsafe_allow_html=True)
