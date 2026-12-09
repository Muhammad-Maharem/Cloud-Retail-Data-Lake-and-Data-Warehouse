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
        diff = con.execute("SELECT COALESCE(SUM(unexplained_diff), 0) FROM dq.reconciliation").fetchone()[0]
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
