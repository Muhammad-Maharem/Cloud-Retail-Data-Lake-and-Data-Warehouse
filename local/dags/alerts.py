"""Telegram alerts for the Toy Store DAGs. Standard library only, so it also runs outside Airflow.

Settings come from environment variables or from local/.local/alerts.env (git-ignored, never committed):

    TELEGRAM_BOT_TOKEN=<token from @BotFather>
    TELEGRAM_CHAT_ID=<your chat id>

With no settings the alert is only printed to the task log, so nothing breaks on a machine
that has not set Telegram up.

Used by the DAGs as:
    on_failure_callback = task_failed     any task that fails sends one message
    check_health task                     fails, and alerts, if dq.reconciliation shows rows
                                          nobody can explain or fact rows lost a key
    check_revenue_anomaly task            alerts (never fails) when the last full day's revenue
                                          is far from the 7 days before it
"""
import json
import os
import urllib.parse
import urllib.request
from pathlib import Path

PROJECT = Path(os.environ.get("TOYSTORE_PROJECT_DIR", Path(__file__).resolve().parents[1]))
ENV_FILE = PROJECT / ".local" / "alerts.env"


def settings():
    """Token and chat id from the environment first, then from .local/alerts.env."""
    values = {}
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip().strip('"').strip("'")
    token = os.environ.get("TELEGRAM_BOT_TOKEN") or values.get("TELEGRAM_BOT_TOKEN")
    chat = os.environ.get("TELEGRAM_CHAT_ID") or values.get("TELEGRAM_CHAT_ID")
    return token, chat


def notify(text):
    """Send text to Telegram. Returns True if it was sent, False if only logged."""
    token, chat = settings()
    print("ALERT:", text)
    if not (token and chat):
        print("(Telegram not set up: add local/.local/alerts.env to receive this on your phone)")
        return False
    data = urllib.parse.urlencode({"chat_id": chat, "text": text, "disable_web_page_preview": "true"}).encode()
    try:
        with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/sendMessage", data=data, timeout=10) as r:
            return json.load(r).get("ok", False)
    except Exception as e:  # an alert must never break the pipeline it reports on
        print("could not reach Telegram:", type(e).__name__)
        return False


def task_failed(context):
    """Airflow on_failure_callback: one message per failed task."""
    ti = context.get("task_instance")
    run = context.get("dag_run")
    error = str(context.get("exception") or "")[:300]
    notify("🔴 Toy Store pipeline failed\n"
           f"DAG: {getattr(ti, 'dag_id', '?')}\n"
           f"Task: {getattr(ti, 'task_id', '?')} (try {getattr(ti, 'try_number', '?')})\n"
           f"Run: {getattr(run, 'run_id', '?')}\n"
           + (f"Error: {error}\n" if error else "")
           + (f"Log: {ti.log_url}" if getattr(ti, "log_url", None) else ""))


def check_health(db_path):
    """Fail (and alert) if any row is unexplained or any fact row lost a dimension key."""
    import duckdb
    con = duckdb.connect(db_path, read_only=True)
    try:
        diff = con.execute("SELECT COALESCE(SUM(ABS(unexplained_diff)), 0) FROM dq.reconciliation").fetchone()[0]
        orphans = con.execute("""SELECT COUNT(*) FROM main_dwh.fact_order_items
                                 WHERE order_date_key IS NULL OR order_time_key IS NULL OR product_key IS NULL
                                    OR device_key IS NULL OR traffic_key IS NULL""").fetchone()[0]
        rows, net = con.execute("SELECT COUNT(*), SUM(net_revenue_usd) FROM main_dwh.fact_order_items").fetchone()
    finally:
        con.close()
    print(f"unexplained rows: {diff}, fact rows with a missing key: {orphans}, fact rows: {rows}, net: {net}")
    if diff or orphans:
        notify("🟠 Toy Store data check failed\n"
               f"Unexplained rows in dq.reconciliation: {diff}\n"
               f"Fact rows with a missing key: {orphans}\n"
               f"Fact rows: {rows:,} · net revenue ${float(net or 0):,.2f}")
        raise ValueError("reconciliation or key check failed, see the alert above")
    return {"unexplained": int(diff), "orphans": int(orphans), "rows": int(rows)}


def daily_revenue(con):
    """Net revenue per order day, oldest first, as [(date, float)]."""
    rows = con.execute("""SELECT d.date_day, SUM(f.net_revenue_usd)
                          FROM main_dwh.fact_order_items f
                          JOIN main_dwh.dim_date d ON f.order_date_key = d.date_key
                          GROUP BY 1 ORDER BY 1""").fetchall()
    return [(r[0], float(r[1])) for r in rows]


def revenue_anomaly(series, window=7, threshold=3.0):
    """Score the last full day of a [(date, revenue)] series against the `window` days before it.

    The newest day in the data is usually still filling up during the day, so the day before it is
    the one checked. Returns a dict with the day, its revenue, the baseline mean, the z-score and
    whether it is an anomaly (|z| above the threshold)."""
    if len(series) < window + 2:
        return None
    day, value = series[-2]
    base = [v for _, v in series[-2 - window:-2]]
    mean = sum(base) / len(base)
    std = (sum((v - mean) ** 2 for v in base) / len(base)) ** 0.5
    if std:
        z = (value - mean) / std
    elif value == mean:
        z = 0.0
    else:
        z = 999.0 if value > mean else -999.0
    return {"day": str(day), "revenue": round(value, 2), "baseline": round(mean, 2),
            "z": round(z, 2), "anomaly": abs(z) > threshold}


def check_revenue_anomaly(db_path, window=7, threshold=3.0):
    """Airflow task: alert on Telegram if the last full day's revenue jumps or drops sharply.
    It only warns, so a big sales day (Black Friday) never stops the pipeline."""
    import duckdb
    con = duckdb.connect(db_path, read_only=True)
    try:
        result = revenue_anomaly(daily_revenue(con), window, threshold)
    finally:
        con.close()
    print("revenue check:", result)
    if result and result["anomaly"]:
        way = "above" if result["z"] > 0 else "below"
        change = (result["revenue"] / result["baseline"] - 1) * 100 if result["baseline"] else 0
        notify(f"{'📈' if result['z'] > 0 else '📉'} Unusual revenue day\n"
               f"Day: {result['day']}\n"
               f"Revenue: ${result['revenue']:,.2f}, {abs(change):.0f}% {way} the {window}-day average "
               f"(${result['baseline']:,.2f})\n"
               f"z-score: {result['z']}")
    return result
