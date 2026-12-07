from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
import mlflow

spark = (SparkSession.builder
         .appName("train_churn_model")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Connexion à MLflow
mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("Churn_Prediction")

print("-> Lecture des features Gold...")
df = spark.read.format("delta").load("/opt/delta/gold/customer_features")

# Colonnes numériques
features_cols = ["tenure_months", "satisfaction_score", "recency_days", "frequency", "monetary_total", "avg_order_value", "total_complaints", "clv"]
df = df.filter(df.churn_30d.isNotNull())

assembler = VectorAssembler(inputCols=features_cols, outputCol="features")
data = assembler.transform(df).select("customer_id", "features", "churn_30d")
data = data.withColumnRenamed("churn_30d", "label")

# Split Train / Test
train, test = data.randomSplit([0.8, 0.2], seed=42)

print("-> Entraînement du modèle GBTClassifier...")
with mlflow.start_run(run_name="GBT_Churn_Model"):
    gbt = GBTClassifier(labelCol="label", featuresCol="features", maxIter=10, maxDepth=5, seed=42)
    model = gbt.fit(train)

    predictions = model.transform(test)
    eval_auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
    eval_acc = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")
    eval_f1 = MulticlassClassificationEvaluator(labelCol="label", metricName="f1")

    auc = eval_auc.evaluate(predictions)
    acc = eval_acc.evaluate(predictions)
    f1 = eval_f1.evaluate(predictions)

    print(f"\n=== RÉSULTATS ML CHURN ===")
    print(f"AUC-ROC  : {auc:.4f}")
    print(f"Accuracy : {acc:.4f}")
    print(f"F1-Score : {f1:.4f}\n")

    # Tracking MLflow (métriques et paramètres uniquement)
    mlflow.log_param("model_type", "GBTClassifier")
    mlflow.log_param("max_iter", 10)
    mlflow.log_metric("auc_roc", auc)
    mlflow.log_metric("accuracy", acc)
    mlflow.log_metric("f1_score", f1)

print("🤖 Modèle Churn entraîné et métriques envoyées à MLflow !")