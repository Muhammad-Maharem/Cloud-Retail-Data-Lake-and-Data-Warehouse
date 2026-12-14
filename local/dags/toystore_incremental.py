"""Toy Store incremental load: new events from Kafka -> ODS -> dbt (incremental) -> curated Parquet.

Runs every 5 minutes. The Kafka consumer (docker compose service "consumer") keeps
writing small CSV files to data/landing/; each run of this DAG:

  check_new_data     stops the run early (tasks shown as skipped) if there is nothing to load
  incremental_load   rules from dq_rules.py, then appends only the new rows to the ODS and
                     moves the watermark (scripts/incremental_load.py)
  dbt_run            incremental models: new order items are added, older items that just
                     got a refund are rebuilt, dimension keys never change
  dbt_snapshot       SCD Type 2 history of the products
  dbt_test           all tests, including reconciliation and "every fact key resolves"
  source_freshness   how long since each ODS table got new rows
  data_health        no unexplained rows and no fact row without a key, or a Telegram alert
  revenue_check      a Telegram warning if the last full day's revenue is far from the week before
  export_curated     writes the star schema to data/curated/ again
  run_report         what this run did and where the watermark is now

It needs an initial load first: trigger toystore_pipeline with {"source": "initial"}.

You can also load straight from data/stream_source/ by watermark, without Kafka:
    airflow dags trigger toystore_incremental --conf '{"from": "source", "until": "2015-02-01"}'
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import DAG, Param

sys.path.insert(0, str(Path(__file__).resolve().parent))  # dags/alerts.py sits next to this file
from alerts import check_health, check_revenue_anomaly, task_failed  # noqa: E402

PROJECT = os.environ.get("TOYSTORE_PROJECT_DIR", str(Path(__file__).resolve().parents[1]))
DB = os.environ.get("DUCKDB_PATH", f"{PROJECT}/data/warehouse/toystore.duckdb")
ENV = {"DUCKDB_PATH": DB, "TOYSTORE_PROJECT_DIR": PROJECT, "DBT_PROFILES_DIR": f"{PROJECT}/dbt_project",
       "DBT_SEND_ANONYMOUS_USAGE_STATS": "False", "PATH": os.environ.get("PATH", "")}
DBT = f"cd {PROJECT}/dbt_project && dbt"


def has_new_data(mode):
    """True if there is something to load: landing files, or rows waiting for a late parent."""
    if mode == "source":
        return True
    import duckdb
    landing = Path(PROJECT) / "data" / "landing"
    done = set()
    if Path(DB).exists():
        try:
            con = duckdb.connect(DB, read_only=True)
        except duckdb.IOException:  # another task (dbt, the initial load) is writing: check again next run
            print("warehouse is busy, skipping this run")
            return False
        try:
            done = {(r[0], r[1]) for r in con.execute("SELECT table_name, file_name FROM ops.processed_files").fetchall()}
        except duckdb.Error:
            done = set()
        finally:
            con.close()
    files = [f for f in landing.glob("*/*.csv") if f.parent.name != "_processed" and (f.parent.name, f.name) not in done]
    if files:
        print(f"{len(files)} landing files to load")
        return True
    if not Path(DB).exists():
        print("no warehouse yet: run the initial load first")
        return False
    try:
        con = duckdb.connect(DB, read_only=True)
    except duckdb.IOException:
        print("warehouse is busy, skipping this run")
        return False
    try:
        waiting = con.execute("SELECT count(*) FROM ops.pending_records").fetchone()[0]
    except duckdb.Error:
        waiting = 0
    finally:
        con.close()
    print(f"no landing files, {waiting} rows waiting for a parent")
    return waiting > 0


with DAG(
    dag_id="toystore_incremental",
    description="Every 5 minutes: load only the new Kafka events into the ODS and update the star schema",
    start_date=datetime(2026, 12, 1),
    schedule=timedelta(minutes=5),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1), "on_failure_callback": task_failed},
    params={"from": Param("landing", enum=["landing", "source"],
                          description="landing = Kafka landing files, source = stream_source CSVs by watermark"),
            "until": Param("", type=["null", "string"], description="only with from=source: load up to this date")},
    tags=["depi", "toystore", "incremental", "kafka"],
) as dag:

    check_new_data = ShortCircuitOperator(
        task_id="check_new_data",
        python_callable=has_new_data,
        op_args=["{{ params['from'] }}"],
    )

    incremental_load = BashOperator(
        task_id="incremental_load",
        bash_command=(f'cd "{PROJECT}" && set -- --from "$TOYSTORE_FROM" --run-id "$TOYSTORE_RUN_ID"; '
                      'if [ -n "$TOYSTORE_UNTIL" ]; then set -- "$@" --until "$TOYSTORE_UNTIL"; fi; '
                      'python scripts/incremental_load.py "$@"'),
        env={**ENV, "TOYSTORE_FROM": "{{ params['from'] }}",
             "TOYSTORE_UNTIL": "{{ params['until'] or '' }}",
             "TOYSTORE_RUN_ID": 'inc-{{ run_id | replace(":", "-") | replace("+", "") }}'},
    )

    dbt_snapshot = BashOperator(task_id="dbt_snapshot", bash_command=f"{DBT} snapshot", env=ENV)
    dbt_run = BashOperator(task_id="dbt_run", bash_command=f"{DBT} run", env=ENV)
    dbt_test = BashOperator(task_id="dbt_test", bash_command=f"{DBT} test", env=ENV)
    source_freshness = BashOperator(task_id="source_freshness", bash_command=f"{DBT} source freshness", env=ENV)
    data_health = PythonOperator(task_id="data_health", python_callable=check_health, op_args=[DB])
    revenue_check = PythonOperator(task_id="revenue_check", python_callable=check_revenue_anomaly, op_args=[DB])
    export_curated = BashOperator(task_id="export_curated", bash_command=f"cd {PROJECT} && python scripts/export_curated.py", env=ENV)

    run_report = BashOperator(
        task_id="run_report",
        bash_command=(f"cd {PROJECT} && python -c \""
                      "import duckdb,os;"
                      "c=duckdb.connect(os.environ['DUCKDB_PATH'],read_only=True);"
                      "print(c.sql('select * from ops.load_log order by logged_at desc limit 6').df().to_string(index=False));"
                      "print(c.sql('select * from ops.watermark order by table_name').df().to_string(index=False));"
                      "print(c.sql('select count(*) rows_, round(sum(net_revenue_usd),2) net_revenue, count(distinct _run_id) load_runs "
                      "from main_dwh.fact_order_items').df().to_string(index=False))\""),
        env=ENV,
    )

    (check_new_data >> incremental_load >> dbt_snapshot >> dbt_run >> dbt_test >> source_freshness
     >> data_health >> revenue_check >> export_curated >> run_report)
