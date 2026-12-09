"""Tests for dags/alerts.py without Telegram or Airflow.

  1. with no settings, an alert is only logged
  2. with settings, the right message goes to the Telegram API (the call is intercepted, nothing is sent)
  3. task_failed builds a message from an Airflow-like context
  4. check_health passes on a good warehouse and fails, with an alert, when a fact row loses a key
"""
import os
import shutil
import sys
import tempfile
import urllib.parse
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import duckdb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "dags"))
import alerts  # noqa: E402

DB = os.environ.get("DUCKDB_PATH", str(ROOT / "data" / "warehouse" / "toystore.duckdb"))
sent = []


class FakeResponse:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return b'{"ok": true}'


def fake_urlopen(url, data=None, timeout=None):
    sent.append((url, urllib.parse.parse_qs(data.decode())))
    return FakeResponse()


def main():
    # 1. no settings: logged only
    with mock.patch.dict(os.environ, {}, clear=False), mock.patch.object(alerts, "ENV_FILE", Path("/nonexistent")):
        os.environ.pop("TELEGRAM_BOT_TOKEN", None)
        os.environ.pop("TELEGRAM_CHAT_ID", None)
        assert alerts.notify("test") is False

    # 2. with settings: one call to sendMessage with the chat id and text
    env = {"TELEGRAM_BOT_TOKEN": "123:test-token", "TELEGRAM_CHAT_ID": "42"}
    with mock.patch.dict(os.environ, env), mock.patch("urllib.request.urlopen", fake_urlopen):
        assert alerts.notify("hello") is True
        url, form = sent[-1]
        assert url.endswith("/bot123:test-token/sendMessage") and form["chat_id"] == ["42"] and form["text"] == ["hello"]

        # 3. failure callback
        ti = SimpleNamespace(dag_id="toystore_incremental", task_id="dbt_test", try_number=2, log_url="http://x/log")
        alerts.task_failed({"task_instance": ti, "dag_run": SimpleNamespace(run_id="r1"), "exception": "boom"})
        text = sent[-1][1]["text"][0]
        assert "toystore_incremental" in text and "dbt_test" in text and "boom" in text and "http://x/log" in text

        # 4. health check: passes on the real warehouse, fails on a copy with a broken key
        assert alerts.check_health(DB)["unexplained"] == 0
        tmp = Path(tempfile.mkdtemp()) / "broken.duckdb"
        shutil.copy(DB, tmp)
        with duckdb.connect(str(tmp)) as con:
            con.execute("UPDATE main_dwh.fact_order_items SET product_key = NULL WHERE order_item_id = 1")
        before = len(sent)
        try:
            alerts.check_health(str(tmp))
            raise AssertionError("check_health should have failed")
        except ValueError:
            pass
        assert len(sent) == before + 1 and "missing key: 1" in sent[-1][1]["text"][0]
    print(f"alerts ok: {len(sent)} messages built, none sent")


if __name__ == "__main__":
    main()
