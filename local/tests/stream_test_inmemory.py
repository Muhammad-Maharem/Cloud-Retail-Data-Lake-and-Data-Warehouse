"""End-to-end test of the streaming path without a Kafka broker.

Uses mockafka (an in-memory stand-in for confluent_kafka) so it runs anywhere,
including CI. It needs an initial load already in DUCKDB_PATH and the dbt project.

  1. send the first 100,000 events, land them, run the incremental load + dbt
  2. send the rest plus 3 broken events, land them, run the incremental load 3 times
     (the refund that points at an unknown item waits, then gets rejected as ORPHAN_KEY)
  3. replay the first 5,000 events again: every one must be recognised and skipped
  4. the fact table must match a full load exactly: 40,025 rows, net revenue 1,853,171.06

Usage: DUCKDB_PATH=... python tests/stream_test_inmemory.py
"""
import os
import subprocess
import sys
from pathlib import Path

import duckdb
from confluent_kafka.admin import NewTopic
from mockafka import FakeAdminClientImpl, FakeConsumer, FakeProducer

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "streaming"), str(ROOT / "scripts")]
import consumer  # noqa: E402
import producer  # noqa: E402
from kafka_config import all_topics  # noqa: E402

DB = os.environ["DUCKDB_PATH"]
os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "False")


class OnePartitionProducer(FakeProducer):
    """mockafka wants an explicit partition; a real broker picks one from the key."""

    def produce(self, topic, value=None, key=None, partition=None, **kw):
        return super().produce(topic, value=value, key=key, partition=0, **kw)


def sh(cmd, cwd=ROOT):
    r = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True)
    if r.returncode:
        print(r.stdout[-3000:], r.stderr[-3000:])
        raise SystemExit(f"failed: {cmd}")
    return r.stdout


def load_and_build():
    out = sh(f'"{sys.executable}" scripts/incremental_load.py')
    sh("dbt build --quiet", cwd=ROOT / "dbt_project")
    return out


def fact():
    c = duckdb.connect(DB, read_only=True)
    r = c.sql("select count(*), round(sum(net_revenue_usd), 2) from main_dwh.fact_order_items").fetchall()[0]
    c.close()
    return int(r[0]), float(r[1])


FakeAdminClientImpl(clean=True).create_topics([NewTopic(t, num_partitions=1) for t in all_topics()])
(ROOT / "data" / "stream_state.json").unlink(missing_ok=True)

print("step 1: first 100,000 events")
producer.main(speed=0, limit=100_000, until=None, reset=True, bad=0, producer=OnePartitionProducer())
consumer.main(batch_size=20_000, flush_seconds=999, idle_exit=0.5, consumer=FakeConsumer())
out = load_and_build()
print([l.strip() for l in out.splitlines() if "reconciled" in l][0], "| fact:", fact())

print("step 2: the rest of the events + 3 broken ones")
producer.main(speed=0, limit=None, until=None, reset=False, bad=3, producer=OnePartitionProducer())
consumer.main(batch_size=50_000, flush_seconds=999, idle_exit=0.5, consumer=FakeConsumer())
for i in range(3):
    load_and_build()
print("fact:", fact())

print("step 3: replay the first 5,000 events")
producer.main(speed=0, limit=5_000, until=None, reset=True, bad=0, producer=OnePartitionProducer())
consumer.main(batch_size=50_000, flush_seconds=999, idle_exit=0.5, consumer=FakeConsumer())
out = load_and_build()
c = duckdb.connect(DB, read_only=True)
last = c.sql("select sum(rows_in), sum(rows_loaded), sum(rows_duplicate_removed), sum(unexplained_diff) "
             "from dq.reconciliation where run_id = (select run_id from ops.load_log order by logged_at desc limit 1)").fetchall()[0]
rej = c.sql("select table_name, rule_code, count(*) from dq.rejected_records group by all order by all").fetchall()
pend = c.sql("select count(*) from ops.pending_records").fetchall()[0][0]
c.close()
print("replay run: rows_in, loaded, skipped as replays, unexplained =", last)
print("rejected:", rej, "| still pending:", pend)

n, net = fact()
print("final fact:", n, net)
ok = (n, net) == (40025, 1853171.06) and last[1] == 0 and last[2] == 5000 and last[3] == 0 and pend == 0 \
    and sorted(r[1] for r in rej) == ["BAD_DATE", "NEG_AMOUNT", "ORPHAN_KEY"]
print("PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
