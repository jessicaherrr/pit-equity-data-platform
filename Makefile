# Every target runs inside the uv-managed virtualenv.
#
# Real data:     make ingest-edgar ingest-fred ingest-tiingo ticks bronze silver dbt-build research
# Fixture data:  make fixture-e2e      (no API keys, about 75 seconds on a laptop)

RUN := uv run
DBT := $(RUN) dbt --no-use-colors
DBT_DIRS := --project-dir dbt --profiles-dir dbt

# dbt and DuckDB resolve PIT_DATA_DIR from the dbt folder, so it has to be absolute.
export PIT_DATA_DIR ?= $(CURDIR)/data
export PIT_CONFIG_DIR ?= $(CURDIR)/config
export SPARK_PROFILE ?= small

SCALE ?= small

FIXTURE_ENV := PIT_DATA_DIR=$(CURDIR)/data_fixture PIT_CONFIG_DIR=$(CURDIR)/tests/fixtures/config SPARK_PROFILE=ci

.PHONY: setup lint format test test-fast \
	ingest-edgar ingest-fred ingest-tiingo validate-universe profile-tiingo \
	ticks bronze silver dbt-build dbt-docs research dashboard dagster \
	fixtures fixture-e2e fixture-dashboard benchmark-ticks clean-fixture

setup:
	uv sync

lint:
	$(RUN) ruff check .
	$(RUN) ruff format --check .
	$(RUN) sqlfluff lint dbt/models dbt/macros dbt/tests

format:
	$(RUN) ruff check --fix .
	$(RUN) ruff format .
	$(RUN) sqlfluff fix dbt/models dbt/macros dbt/tests

# Unit tests only: no Spark, no fixture pipeline.
test-fast:
	$(RUN) pytest -m "not spark and not e2e"

test:
	$(RUN) pytest

# --- ingestion (needs .env) -------------------------------------------------

ingest-edgar:
	$(RUN) python -m ingestion.edgar

ingest-fred:
	$(RUN) python -m ingestion.fred

# Stops when the free tier's hourly budget is used up; run again to continue,
# or use `make ingest-tiingo WAIT=1` to sleep through the limit.
ingest-tiingo:
	$(RUN) python -m ingestion.tiingo $(if $(WAIT),--wait,)

validate-universe:
	$(RUN) python -m ingestion.validate_universe

profile-tiingo:
	$(RUN) python -m ingestion.profile_tiingo

ticks:
	$(RUN) python -m ingestion.tick_generator --scale $(SCALE)

# --- Spark and dbt -----------------------------------------------------------

bronze:
	$(RUN) python -m spark_jobs.run bronze

silver:
	$(RUN) python -m spark_jobs.run silver

dbt-build:
	mkdir -p $(PIT_DATA_DIR)/gold
	$(DBT) build $(DBT_DIRS)

dbt-docs:
	$(DBT) docs generate $(DBT_DIRS)
	$(DBT) docs serve $(DBT_DIRS)

# --- research and apps -------------------------------------------------------

research:
	$(RUN) python -m research.factor_ic
	$(RUN) python -m research.backtest
	$(RUN) python -m research.ml_model
	$(RUN) python -m research.leakage_demo

dashboard:
	$(RUN) streamlit run dashboard/app.py

dagster:
	mkdir -p .dagster_home
	DAGSTER_HOME=$(CURDIR)/.dagster_home $(RUN) dagster dev

# --- fixture run ---------------------------------------------------------------

clean-fixture:
	rm -rf data_fixture

fixtures: clean-fixture
	$(FIXTURE_ENV) $(RUN) python -m tests.fixtures.build_fixtures --out data_fixture
	$(FIXTURE_ENV) $(RUN) python -m ingestion.tick_generator --scale tiny

# The whole pipeline on fixture data, as CI runs it.
fixture-e2e: fixtures
	$(FIXTURE_ENV) $(RUN) python -m spark_jobs.run all
	mkdir -p data_fixture/gold
	$(FIXTURE_ENV) $(DBT) build $(DBT_DIRS)
	$(FIXTURE_ENV) $(RUN) python -m research.factor_ic
	$(FIXTURE_ENV) $(RUN) python -m research.backtest
	$(FIXTURE_ENV) $(RUN) python -m research.ml_model
	$(FIXTURE_ENV) $(RUN) python -m research.leakage_demo

fixture-dashboard:
	$(FIXTURE_ENV) $(RUN) streamlit run dashboard/app.py

benchmark-ticks:
	$(RUN) python -m spark_jobs.benchmark_ticks
