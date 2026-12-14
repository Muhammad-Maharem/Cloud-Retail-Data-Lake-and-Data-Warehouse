"""Toy Store full / initial load: raw CSV -> validated Parquet -> DuckDB ODS -> dbt star schema -> curated Parquet.

Run it by hand from the Airflow UI (Trigger DAG w/ config) or the CLI:
    airflow dags trigger toystore_pipeline
    airflow dags trigger toystore_pipeline --conf '{"source": "initial"}'

source = "raw"        full load of the real Maven files (the default)
source = "raw_dirty"  full load of a copy with 300 planted problems; the validator must catch all of them
source = "initial"    initial load: only the history before 2015-01-01. The rest arrives later
                      through Kafka and the toystore_incremental DAG.

Every mode rebuilds the ODS and the star schema from scratch (dbt --full-refresh).

The tasks call the scripts in scripts/ and the dbt project in dbt_project/, so the
same steps also run without Airflow (see local/README.md).
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param

sys.path.insert(0, str(Path(__file__).resolve().parent))  # dags/alerts.py sits next to this file
from alerts import check_health, check_revenue_anomaly, task_failed  # noqa: E402

PROJECT = os.environ.get("TOYSTORE_PROJECT_DIR", str(Path(__file__).resolve().parents[1]))
DB = os.environ.get("DUCKDB_PATH", f"{PROJECT}/data/warehouse/toystore.duckdb")
ENV = {"DUCKDB_PATH": DB, "TOYSTORE_PROJECT_DIR": PROJECT, "DBT_PROFILES_DIR": f"{PROJECT}/dbt_project",
       "DBT_SEND_ANONYMOUS_USAGE_STATS": "False", "PATH": os.environ.get("PATH", "")}
DBT = f"cd {PROJECT}/dbt_project && dbt"

with DAG(
    dag_id="toystore_pipeline",
    description="Validate raw files, load the ODS, build and test the star schema with dbt, export curated Parquet",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1), "on_failure_callback": task_failed},
    params={"source": Param("raw", enum=["raw", "raw_dirty", "initial"],
                            description="raw = real files, raw_dirty = copy with planted problems, initial = history before 2015 only")},
    tags=["depi", "toystore", "dbt", "duckdb"],
) as dag:

    make_dirty_copy = BashOperator(
        task_id="make_dirty_copy",
        bash_command=(f'cd "{PROJECT}" && case "$TOYSTORE_SOURCE" in '
                      'raw_dirty) python scripts/inject_issues.py ;; '
                      'initial) python scripts/split_initial_incremental.py && rm -rf data/landing data/stream_state.json ;; '
                      '*) echo "source=raw, nothing to prepare" ;; esac'),
        env={**ENV, "TOYSTORE_SOURCE": "{{ params.source }}"},
    )

    validate_raw = BashOperator(
        task_id="validate_raw",
        bash_command=f'cd "{PROJECT}" && python scripts/validate_raw.py --source "$TOYSTORE_SOURCE" --run-id "$TOYSTORE_RUN_ID"',
        env={**ENV, "TOYSTORE_SOURCE": "{{ params.source }}", "TOYSTORE_RUN_ID": '{{ run_id | replace(":", "-") | replace("+", "") }}'},
    )

    load_ods = BashOperator(
        task_id="load_ods",
        bash_command=f'cd "{PROJECT}" && python scripts/load_to_ods.py --mode "$TOYSTORE_MODE"',
        env={**ENV, "TOYSTORE_MODE": '{{ "initial" if params.source == "initial" else "full" }}'},
    )

    dbt_run_staging = BashOperator(task_id="dbt_run_staging", bash_command=f"{DBT} run --select staging --full-refresh", env=ENV)
    dbt_test_staging = BashOperator(task_id="dbt_test_staging",
                                    bash_command=f"{DBT} test --select staging assert_reconciliation_balanced", env=ENV)
    # SCD Type 2 history of the products (dbt_project/snapshots/snap_products.yml)
    dbt_snapshot = BashOperator(task_id="dbt_snapshot", bash_command=f"{DBT} snapshot", env=ENV)
    dbt_run_marts = BashOperator(task_id="dbt_run_marts", bash_command=f"{DBT} seed && {DBT} run --select marts --full-refresh", env=ENV)
    dbt_test_marts = BashOperator(task_id="dbt_test_marts",
                                  bash_command=f"{DBT} test --select marts assert_fact_keys_resolve", env=ENV)

    # how long since each ODS table got new rows; warns after 12 hours, fails after 7 days
    source_freshness = BashOperator(task_id="source_freshness", bash_command=f"{DBT} source freshness", env=ENV)
    # every row accounted for and every fact key resolved, or a Telegram alert and a failed task
    data_health = PythonOperator(task_id="data_health", python_callable=check_health, op_args=[DB])
    revenue_check = PythonOperator(task_id="revenue_check", python_callable=check_revenue_anomaly, op_args=[DB])

    export_curated = BashOperator(task_id="export_curated", bash_command=f"cd {PROJECT} && python scripts/export_curated.py", env=ENV)

    run_report = BashOperator(
        task_id="run_report",
        bash_command=(f"cd {PROJECT} && python -c \""
                      "import json,duckdb,os;"
                      "c=duckdb.connect(os.environ['DUCKDB_PATH'],read_only=True);"
                      "print(c.sql('select * from dq.reconciliation').df().to_string(index=False));"
                      "print(c.sql('select count(*) rows_, round(sum(net_revenue_usd),2) net_revenue from main_dwh.fact_order_items').df().to_string(index=False));"
                      "s=json.load(open('data/processed/_dq/dq_summary.json'));"
                      "print('answer key:', s.get('answer_key', 'no manifest for this source'))\""),
        env=ENV,
    )

    (make_dirty_copy >> validate_raw >> load_ods >> dbt_run_staging >> dbt_test_staging >> dbt_snapshot
     >> dbt_run_marts >> dbt_test_marts >> source_freshness >> data_health >> revenue_check >> export_curated >> run_report)
