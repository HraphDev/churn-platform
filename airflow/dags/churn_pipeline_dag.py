"""
DAG Airflow : ChurnScope — Pipeline end-to-end
Enchaîne : Bronze → Silver → Gold → Churn ML → Uplift ML
Utilise BashOperator + docker exec pour lancer Spark depuis le conteneur Airflow.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "churn-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# Commande de base pour exécuter Spark dans le conteneur existant
SPARK_CMD = (
    "docker exec churn-spark /opt/spark/bin/spark-submit "
    "--master local[*] "
    "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
    "/opt/spark-apps/{script}"
)

with DAG(
    dag_id="churn_pipeline",
    description="Pipeline ChurnScope : ingestion → lakehouse → ML → uplift",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["churn", "lakehouse", "ml"],
) as dag:

    # Tâche 1 : Bronze
    bronze = BashOperator(
        task_id="bronze_ingest",
        bash_command=SPARK_CMD.format(script="bronze_ingest.py"),
    )

    # Tâche 2 : Silver
    silver = BashOperator(
        task_id="silver_transform",
        bash_command=SPARK_CMD.format(script="silver_transform.py"),
    )

    # Tâche 3 : Gold
    gold = BashOperator(
        task_id="gold_features",
        bash_command=SPARK_CMD.format(script="gold_features_clv.py"),
    )

    # Tâche 4 : Modèle Churn
    train_churn = BashOperator(
        task_id="train_churn_model",
        bash_command=SPARK_CMD.format(script="train_churn_model.py"),
    )

    # Tâche 5 : Modèle Uplift
    train_uplift = BashOperator(
        task_id="train_uplift_model",
        bash_command=SPARK_CMD.format(script="train_uplift_model.py"),
    )

    # Dépendances
    bronze >> silver >> gold >> [train_churn, train_uplift]