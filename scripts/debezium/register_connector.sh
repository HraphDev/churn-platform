#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="http://localhost:8083"
CONNECTOR_NAME="churn-connector"

echo "-> Suppression de l'ancien connecteur (si existe)..."
curl -s -X DELETE "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" > /dev/null || true

echo "-> Enregistrement du connecteur ${CONNECTOR_NAME}..."
curl -s -X POST "${CONNECT_URL}/connectors" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "'"${CONNECTOR_NAME}"'",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "admin",
      "database.password": "admin",
      "database.dbname": "churn",
      "table.include.list": "public.customers,public.orders,public.churn_labels,public.campaign_log",
      "topic.prefix": "churn",
      "plugin.name": "pgoutput",
      "slot.name": "churn_slot",
      "publication.name": "churn_publication",
      "publication.autocreate.mode": "filtered",
      "snapshot.mode": "initial",
      "key.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "key.converter.schemas.enable": "false",
      "value.converter.schemas.enable": "false"
    }
  }'

echo ""
echo "-> Connecteur enregistre !"