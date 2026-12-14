# One-command demo of the local build on Linux or macOS (on Windows use .\demo.ps1).
#   make demo      data, containers, initial load, dashboard
#   make stream    send the 2015 events through Kafka (after make demo)
#   make test      the same checks CI runs, without Docker
#   make stop      stop the containers (keeps them and the Kafka data)

SHELL := /bin/bash
RUN_ID := demo_$(shell date +%Y%m%dT%H%M%S)
export DUCKDB_PATH ?= $(CURDIR)/data/warehouse/toystore.duckdb
export DBT_PROFILES_DIR ?= $(CURDIR)/dbt_project

.PHONY: demo data up wait-airflow initial stream test stop

demo: data up wait-airflow initial
	@echo "Dashboard http://localhost:8501 · Airflow http://localhost:8080 · Kafka UI http://localhost:8081"

data:
	@ls data/raw/*.csv >/dev/null 2>&1 || python3 scripts/get_raw_data.py
	@mkdir -p data/warehouse

up:
	docker compose up -d

wait-airflow:
	@echo -n "waiting for Airflow"; until curl -sf http://localhost:8080/api/v2/monitor/health >/dev/null; do echo -n .; sleep 10; done; echo " ready"

initial:
	docker compose exec airflow airflow dags unpause toystore_pipeline
	docker compose exec airflow airflow dags trigger toystore_pipeline --run-id $(RUN_ID) --conf '{"source": "initial"}'
	@echo -n "initial load"; until docker compose exec airflow airflow dags list-runs toystore_pipeline -o plain | grep $(RUN_ID) | grep -Eq "success|failed"; do echo -n .; sleep 10; done
	@docker compose exec airflow airflow dags list-runs toystore_pipeline -o plain | grep $(RUN_ID) | grep -q success && echo " success" || (echo " failed: see http://localhost:8080"; exit 1)

stream:
	docker compose exec airflow airflow dags unpause toystore_incremental
	docker compose run --rm producer --speed 86400

test: data
	python3 scripts/inject_issues.py && python3 scripts/validate_raw.py --source raw_dirty --run-id test-dirty
	python3 scripts/validate_raw.py --source raw --run-id test-full && python3 scripts/load_to_ods.py --mode full
	cd dbt_project && dbt build --full-refresh && dbt source freshness
	tmp_db=$$(mktemp -u /tmp/toystore_scd2_XXXXXX.duckdb); cp "$(DUCKDB_PATH)" "$$tmp_db" && DUCKDB_PATH="$$tmp_db" python3 tests/scd2_products_test.py; rc=$$?; rm -f "$$tmp_db"; test $$rc -eq 0 && python3 tests/alerts_test.py

stop:
	docker compose stop
