# Makefile — ChurnScope
SHELL := /bin/bash
COMPOSE := docker compose
PY      := python

# Charger .env si présent
-include .env
export

# ─── Démarrage ──────────────────────────────────────────────────
.PHONY: up
up:
	$(COMPOSE) up -d
	@echo "✅ Core démarré : Postgres :$(POSTGRES_PORT) · Kafka :$(KAFKA_PORT) · Connect :$(CONNECT_PORT)"

.PHONY: up-spark
up-spark:
	$(COMPOSE) --profile spark up -d
	@echo "✅ Core + Spark · Spark UI : http://localhost:$(SPARK_UI_PORT)"

.PHONY: up-mlops
up-mlops:
	$(COMPOSE) --profile spark --profile mlops up -d
	@echo "✅ Core + Spark + MLflow + Airflow"
	@echo "   MLflow   : http://localhost:$(MLFLOW_PORT)"
	@echo "   Airflow  : http://localhost:$(AIRFLOW_PORT) (admin/${AIRFLOW_ADMIN_PASSWORD})"

.PHONY: up-viz
up-viz:
	$(COMPOSE) --profile viz up -d
	@echo "✅ Core + Superset + Grafana"

.PHONY: up-all
up-all:
	$(COMPOSE) --profile spark --profile mlops --profile viz up -d
	@echo "✅ Stack complète"

.PHONY: down
down:
	$(COMPOSE) --profile spark --profile mlops --profile viz down

.PHONY: reset
reset:
	@echo "⚠️  Suppression complète des volumes et données (Postgres, Kafka, Delta, MLflow)…"
	$(COMPOSE) --profile spark --profile mlops --profile viz down -v
	rm -rf data/postgres data/kafka data/delta data/checkpoints data/mlruns
	@echo "✅ Reset terminé"

.PHONY: logs
logs:
	$(COMPOSE) logs -f --tail=100

.PHONY: ps
ps:
	$(COMPOSE) --profile spark --profile mlops --profile viz ps

# ─── Setup projet ──────────────────────────────────────────────
.PHONY: install
install:
	$(PY) -m pip install -r requirements.txt

.PHONY: env
env:
	@test -f .env || cp .env.example .env
	@echo "✅ .env prêt — pense à générer AIRFLOW_FERNET_KEY"

# ─── Données ───────────────────────────────────────────────────
.PHONY: load
load:
	$(PY) scripts/load_data.py

.PHONY: click-stream
click-stream:
	$(PY) scripts/click_stream_generator.py

# ─── Debezium ──────────────────────────────────────────────────
.PHONY: connector
connector:
	bash scripts/debezium/register_connector.sh

.PHONY: connector-status
connector-status:
	@curl -s http://localhost:$(CONNECT_PORT)/connectors/churn-connector/status | python -m json.tool

# ─── Spark jobs ────────────────────────────────────────────────
.PHONY: bronze
.PHONY: bronze
bronze:
	docker exec -it churn-spark /opt/spark/bin/spark-submit \
		--master local[*] \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
		--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
		/opt/spark-apps/bronze_ingest.py

.PHONY: silver
silver:
	docker exec -it churn-spark /opt/spark/bin/spark-submit \
		--master local[*] \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
		--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
		/opt/spark-apps/silver_transform.py

.PHONY: bronze-stream
bronze-stream:
	docker exec -it churn-spark /opt/spark/bin/spark-submit \
		--master spark://spark:7077 \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
		--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
		/opt/spark-apps/bronze_stream_clicks.py
.PHONY: gold
gold:
	docker exec -it churn-spark /opt/spark/bin/spark-submit \
		--master local[*] \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
		--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
		/opt/spark-apps/gold_features_clv.py
# ─── Tests rapides ─────────────────────────────────────────────
.PHONY: test-pg
test-pg:
	docker exec -it churn-postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -c "SELECT COUNT(*) FROM customers;"
	docker exec -it churn-postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -c "SELECT COUNT(*) FROM orders;"

.PHONY: test-topics
test-topics:
	docker exec -it churn-kafka kafka-topics --bootstrap-server localhost:9092 --list

.PHONY: help
help:
	@echo "── Démarrage ──"
	@echo "  make up            → Core (Postgres + Kafka + Debezium)"
	@echo "  make up-spark      → + Spark"
	@echo "  make up-mlops      → + Spark + MLflow + Airflow"
	@echo "  make up-viz        → + Superset + Grafana"
	@echo "  make up-all        → Tout"
	@echo ""
	@echo "── Données ──"
	@echo "  make env           → Créer .env depuis .env.example"
	@echo "  make install       → pip install requirements.txt"
	@echo "  make load          → Charger les données dans Postgres"
	@echo "  make connector     → Enregistrer le connecteur Debezium"
	@echo "  make click-stream  → Démarrer le générateur de clics"
	@echo ""
	@echo "── Spark ──"
	@echo "  make bronze        → Job Spark Bronze (batch)"
	@echo "  make bronze-stream → Job Spark Bronze (streaming)"
	@echo "  make silver        → Job Spark Silver (nettoyage + Great Expectations)"
	@echo ""
	@echo "── Maintenance ──"
	@echo "  make ps · make logs · make down · make reset"

.PHONY: train-churn
train-churn:
	docker exec -it churn-spark /opt/spark/bin/spark-submit \
		--master local[*] \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
		--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
		/opt/spark-apps/train_churn_model.py
.PHONY: train-uplift
train-uplift:
	docker exec -it churn-spark /opt/spark/bin/spark-submit \
		--master local[*] \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
		--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
		/opt/spark-apps/train_uplift_model.py