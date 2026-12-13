# Lệnh tắt cho dự án (cần GNU Make; trên Windows khuyến nghị dùng scripts/dev.ps1)
COMPOSE := docker compose
POSTGRES_USER ?= admin
POSTGRES_DB ?= ecommerce

.PHONY: help up down reset ps logs health config hdfs psql spark-version download-data prepare-data init-hdfs init-pg setup-nifi verify init-hive run-spark trigger-dag backup benchmark beeline stats

help:
	@echo "up            - khoi dong toan bo he thong"
	@echo "down          - dung va xoa container (giu volume)"
	@echo "reset         - XOA toan bo volume roi khoi dong lai"
	@echo "ps            - trang thai cac service"
	@echo "logs          - theo doi log (tat ca)"
	@echo "health        - trang thai health"
	@echo "config        - validate docker-compose.yml"
	@echo "hdfs          - liet ke thu muc goc HDFS"
	@echo "psql          - mo psql cua database ecommerce"
	@echo "spark-version - kiem tra Spark"
	@echo "download-data - tai 2019-Oct.csv va PostgreSQL JDBC driver"
	@echo "prepare-data  - tach du lieu nguon thanh orders.csv + clickstream_*.log"
	@echo "init-hdfs     - khoi tao thu muc HDFS Phase 1"
	@echo "init-pg       - khoi tao bang & nap orders_raw Phase 1"
	@echo "setup-nifi    - tao, export template va chay flow NiFi"
	@echo "verify        - doi soat du lieu HDFS & Postgres Phase 1"
	@echo "init-hive     - khoi tao database bigdata trong Hive"
	@echo "run-spark     - chay 3 Spark job Phase 2"
	@echo "trigger-dag   - unpause va trigger Airflow DAG bigdata_ops_pipeline"
	@echo "backup        - sao luu cac named volume ra ./backups/"
	@echo "benchmark     - do benchmark HDFS, docker stats va Spark 1 vs 2 workers"
	@echo "beeline       - mo HiveServer2 CLI"
	@echo "stats         - xem RAM/CPU cac container"

up:
	$(COMPOSE) up -d
	$(COMPOSE) ps

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v
	$(COMPOSE) up -d

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=200

health:
	docker inspect --format "{{.Name}} {{.State.Health.Status}}" \
		namenode datanode postgres-db nifi hive-metastore hive-server spark-master airflow

config:
	$(COMPOSE) config --quiet && echo "OK: docker-compose.yml hop le"

hdfs:
	$(COMPOSE) exec namenode hdfs dfs -ls /

psql:
	$(COMPOSE) exec postgres-db psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

spark-version:
	$(COMPOSE) exec spark-master /opt/spark/bin/spark-submit --version

download-data:
	python scripts/download_data.py

prepare-data:
	python scripts/prepare.py

init-hdfs:
	$(COMPOSE) exec -T namenode bash /scripts/init_hdfs.sh

init-pg:
	$(COMPOSE) exec -T postgres-db psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -v ON_ERROR_STOP=1 < postgres/init/01_schema.sql

setup-nifi:
	python scripts/setup_nifi_flow.py --start

verify:
	python scripts/verify_storage.py

init-hive:
	$(COMPOSE) exec -T hive-server beeline -u jdbc:hive2://localhost:10000 -f /dev/stdin < hive/init/01_databases.sql

run-spark:
	$(COMPOSE) exec -T spark-master /opt/spark/bin/spark-submit --properties-file /opt/spark-apps/conf/spark-defaults.conf --jars /opt/spark-apps/jars/postgresql-42.7.14.jar /opt/spark-apps/jobs/ingest_to_parquet.py
	$(COMPOSE) exec -T spark-master /opt/spark/bin/spark-submit --properties-file /opt/spark-apps/conf/spark-defaults.conf --jars /opt/spark-apps/jars/postgresql-42.7.14.jar /opt/spark-apps/jobs/sync_postgres_to_hive.py
	$(COMPOSE) exec -T spark-master /opt/spark/bin/spark-submit --properties-file /opt/spark-apps/conf/spark-defaults.conf --jars /opt/spark-apps/jars/postgresql-42.7.14.jar /opt/spark-apps/jobs/distributed_summary.py

trigger-dag:
	$(COMPOSE) exec -T airflow airflow dags unpause bigdata_ops_pipeline
	$(COMPOSE) exec -T airflow airflow dags trigger bigdata_ops_pipeline

backup:
	powershell -ExecutionPolicy Bypass -File scripts/backup_volumes.ps1 -Action backup

benchmark:
	python scripts/run_benchmark.py

beeline:
	$(COMPOSE) exec hive-server beeline -u jdbc:hive2://localhost:10000

stats:
	docker stats --no-stream
