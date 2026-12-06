# docker/airflow/Dockerfile
FROM apache/airflow:2.8.4-python3.10

USER airflow

# Providers et libs utiles pour le DAG
RUN pip install --no-cache-dir \
    apache-airflow-providers-apache-spark==4.7.1 \
    apache-airflow-providers-postgres==5.10.2 \
    apache-airflow-providers-http==4.11.1 \
    mlflow==2.11.3 \
    great_expectations==0.18.12 \
    delta-spark==3.0.0 \
    psycopg2-binary==2.9.9 \
    pandas==2.2.1 \
    numpy==1.26.4