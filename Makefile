.PHONY: help setup test lint up down backfill eod dbt stream publish dashboard clean

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

setup:  ## Create venv and install dev + core deps
	python3 -m venv .venv
	. .venv/bin/activate && pip install -U pip && pip install -e ".[dev,serving,dbt]"

test:  ## Run unit tests (no infra needed)
	. .venv/bin/activate && PYTHONPATH=src pytest -q

lint:  ## Ruff lint + format check
	. .venv/bin/activate && ruff check src tests ingestion batch streaming serving && ruff format --check .

up:  ## Start the full docker-compose stack
	docker compose up -d --build

down:  ## Stop the stack
	docker compose down

backfill:  ## Backfill Kraken history -> BRONZE parquet (INTERVAL=1440)
	. .venv/bin/activate && PYTHONPATH=src python -m ingestion.backfill --interval $(or $(INTERVAL),1440)

eod:  ## Run the Polars EOD MACD batch -> SILVER/GOLD parquet
	. .venv/bin/activate && PYTHONPATH=src python -m batch.eod_polars --fetch

dbt:  ## Build dbt models + tests (duckdb target over the parquet)
	. .venv/bin/activate && cd dbt && DBT_PROFILES_DIR=. \
		SILVER_PARQUET=../data/silver/candles_macd.parquet \
		DBT_DUCKDB_PATH=../data/warehouse.duckdb dbt build

stream:  ## Launch the Spark structured-streaming MACD job
	docker compose exec spark spark-submit \
		--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
		streaming/spark_macd_stream.py

backtest:  ## Run the distributed Spark signal backtest -> GOLD backtest tables
	docker compose exec spark bash -lc 'touch /tmp/empty.conf'
	docker compose exec -e PYTHONPATH=/app/src spark spark-submit \
		--properties-file /tmp/empty.conf --driver-memory 1200m --master "local[2]" \
		--conf spark.sql.shuffle.partitions=4 \
		/app/lake/spark_backtest.py --source parquet \
		--input /app/data/silver/candles_macd.parquet --out /app/data/gold_backtest

publish:  ## Publish GOLD marts -> Timescale (needs `make dbt` first)
	. .venv/bin/activate && PYTHONPATH=src \
		TIMESCALE_DSN="host=localhost port=5433 dbname=macd user=macd password=macd" \
		DBT_DUCKDB_PATH=data/warehouse.duckdb python -m serving.publish_to_timescale

dashboard:  ## Run the Streamlit dashboard locally against parquet
	. .venv/bin/activate && PYTHONPATH=src SILVER_PARQUET=data/silver/candles_macd.parquet \
		streamlit run serving/streamlit_app.py

clean:  ## Remove local data + build artifacts
	rm -rf data target dbt/target .pytest_cache
