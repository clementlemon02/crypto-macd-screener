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

ICEBERG_CONF = --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
	--conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
	--conf spark.sql.catalog.lake.catalog-impl=org.apache.iceberg.nessie.NessieCatalog \
	--conf spark.sql.catalog.lake.uri=http://nessie:19120/api/v2 \
	--conf spark.sql.catalog.lake.ref=main \
	--conf spark.sql.catalog.lake.warehouse=s3://warehouse \
	--conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
	--conf spark.sql.catalog.lake.s3.endpoint=http://minio:9000 \
	--conf spark.sql.catalog.lake.s3.path-style-access=true

medallion:  ## Build BRONZE->SILVER->GOLD in the Iceberg lakehouse (add REFRESH=1 to rebuild)
	docker compose exec spark bash -lc 'touch /tmp/empty.conf'
	docker compose exec -e PYTHONPATH=/app/src spark spark-submit \
		--properties-file /tmp/empty.conf \
		--packages org.apache.iceberg:iceberg-nessie:1.5.0 \
		--conf spark.jars.ivy=/tmp/.ivy2 --conf spark.executorEnv.PYTHONPATH=/app/src \
		--driver-memory 1400m --master "local[2]" --conf spark.sql.shuffle.partitions=4 \
		$(ICEBERG_CONF) \
		/app/lake/build_medallion.py --bronze-src /app/data/bronze \
		$(if $(REFRESH),--full-refresh,)

thrift:  ## Start the Spark Thrift server (needed by `make dbt-lake`)
	docker compose exec spark bash -lc 'touch /tmp/empty.conf'
	docker compose exec -d spark /opt/spark/sbin/start-thriftserver.sh \
		--properties-file /tmp/empty.conf --master "local[2]" --driver-memory 1400m \
		--packages org.apache.iceberg:iceberg-nessie:1.5.0 --conf spark.jars.ivy=/tmp/.ivy2 \
		$(ICEBERG_CONF) --conf spark.sql.defaultCatalog=lake \
		--hiveconf hive.server2.thrift.port=10000 \
		--hiveconf hive.server2.thrift.bind.host=0.0.0.0
	@echo "thrift starting; it needs ~60s and a 'default' namespace (make thrift-init)"

thrift-init:  ## Create the namespaces dbt-spark expects in the lake catalog
	. .venv/bin/activate && python -c "\
from pyhive import hive; c=hive.Connection(host='localhost',port=10000,database='silver').cursor(); \
[c.execute('CREATE NAMESPACE IF NOT EXISTS '+n) for n in ('default','gold')]; print('namespaces ready')"

dbt-lake:  ## Build GOLD in the Iceberg lakehouse with dbt (needs `make thrift`)
	. .venv/bin/activate && cd dbt && DBT_PROFILES_DIR=. dbt build --target spark

NESSIE_CONF = --packages org.apache.iceberg:iceberg-nessie:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1 \
	--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions \
	--conf spark.sql.catalog.lake.client-api-version=2

wap:  ## Write-Audit-Publish a SILVER rebuild on a Nessie branch (FAIL=1 to prove main is safe)
	docker compose exec spark bash -lc 'touch /tmp/empty.conf'
	docker compose exec -e PYTHONPATH=/app/src:/app/lake spark spark-submit \
		--properties-file /tmp/empty.conf --conf spark.jars.ivy=/tmp/.ivy2 \
		--conf spark.executorEnv.PYTHONPATH=/app/src \
		--driver-memory 1400m --master "local[2]" --conf spark.sql.shuffle.partitions=4 \
		$(ICEBERG_CONF) $(NESSIE_CONF) \
		/app/lake/wap.py $(if $(FAIL),--fail-audit,)
		# NESSIE_CONF must come last: it re-declares spark.sql.extensions to include
		# the Nessie extension, and a later --conf wins.

NESSIE_VERSION = 0.90.4

gc:  ## Reclaim lakehouse storage with ref-aware Nessie GC (CUTOFF=1 commit by default)
	docker compose exec spark bash -lc '\
	  [ -f /tmp/nessie-gc.jar ] || curl -sSL -o /tmp/nessie-gc.jar \
	    https://github.com/projectnessie/nessie/releases/download/nessie-$(NESSIE_VERSION)/nessie-gc-$(NESSIE_VERSION).jar; \
	  java -jar /tmp/nessie-gc.jar gc --uri http://nessie:19120/api/v2 --inmemory \
	    -c $(or $(CUTOFF),1) \
	    -I s3.access-key-id=$${AWS_ACCESS_KEY_ID:-minio} \
	    -I s3.secret-access-key=$${AWS_SECRET_ACCESS_KEY:-minio12345} \
	    -I s3.endpoint=http://minio:9000 -I s3.path-style-access=true'

maintain:  ## Iceberg maintenance: expire snapshots + remove orphan files
	docker compose exec spark bash -lc 'touch /tmp/empty.conf'
	docker compose exec spark spark-submit --properties-file /tmp/empty.conf \
		--packages org.apache.iceberg:iceberg-nessie:1.5.0 --conf spark.jars.ivy=/tmp/.ivy2 \
		--driver-memory 1200m --master "local[2]" $(ICEBERG_CONF) \
		/app/lake/maintenance.py

ml-dataset:  ## Export a point-in-time training set, pinned to a new Nessie tag
	. .venv/bin/activate && PYTHONPATH=src python -m ml.dataset --horizon $(or $(HORIZON),5)

ml-train:  ## Train the direction classifier (DATASET=... or newest under data/ml)
	. .venv/bin/activate && PYTHONPATH=src python -m ml.train \
		--dataset $(or $(DATASET),$(shell ls -td data/ml/*/ 2>/dev/null | head -1))

ml-score:  ## Score latest candles, publish model confidence to Timescale
	. .venv/bin/activate && PYTHONPATH=src \
		TIMESCALE_DSN="host=localhost port=5433 dbname=macd user=macd password=macd" \
		python -m ml.score --horizon $(or $(HORIZON),5)

mlflow-ui:  ## Browse MLflow runs (sqlite backend)
	. .venv/bin/activate && mlflow ui --backend-store-uri sqlite:///mlflow.db --port 5000

lakehouse:  ## Query the Iceberg lakehouse with DuckDB (medallion row counts)
	. .venv/bin/activate && PYTHONPATH=src python -m lake.query_lakehouse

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
