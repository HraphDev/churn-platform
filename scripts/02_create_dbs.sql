-- scripts/02_create_dbs.sql — bases supplémentaires dans le même Postgres
-- (MLflow, Airflow et Superset partagent l'instance PostgreSQL)

CREATE DATABASE mlflow;
CREATE DATABASE airflow;
CREATE DATABASE superset;