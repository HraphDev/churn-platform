"""
Modèle Uplift (X-learner simplifié)
- Modèle 1 (mu_0) : entraîné sur le GROUPE CONTRÔLE (treatment=0)
- Modèle 2 (mu_1) : entraîné sur le GROUPE TRAITÉ (treatment=1)
- Uplift prédit = p_churn_control - p_churn_treated
"""
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql.functions import col, udf, when
from pyspark.sql.types import FloatType
import mlflow

spark = (SparkSession.builder
         .appName("train_uplift_model")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("Uplift_Modeling")

print("-> Lecture des features Uplift...")
df = spark.read.format("delta").load("/opt/delta/gold/uplift_features")

features_cols = ["clv", "recency_days", "frequency", "monetary_total"]
assembler = VectorAssembler(inputCols=features_cols, outputCol="features")
data = assembler.transform(df).select("customer_id", "features", "treatment", "churn_30d_after")
data = data.withColumnRenamed("churn_30d_after", "label")

# Split par groupe
control = data.filter(col("treatment") == 0)
treated = data.filter(col("treatment") == 1)

print(f"   Groupe contrôle : {control.count()} clients")
print(f"   Groupe traité   : {treated.count()} clients")

ctrl_train, ctrl_test = control.randomSplit([0.8, 0.2], seed=42)
trt_train, trt_test = treated.randomSplit([0.8, 0.2], seed=42)

print("-> Entraînement des 2 modèles GBT (contrôle + traité)...")
with mlflow.start_run(run_name="XLearner_Uplift_Model"):

    gbt_control = GBTClassifier(labelCol="label", featuresCol="features", maxIter=10, maxDepth=5, seed=42)
    model_control = gbt_control.fit(ctrl_train)

    gbt_treated = GBTClassifier(labelCol="label", featuresCol="features", maxIter=10, maxDepth=5, seed=42)
    model_treated = gbt_treated.fit(trt_train)

    pred_ctrl = model_control.transform(ctrl_test)
    pred_trt = model_treated.transform(trt_test)

    eval_auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
    auc_control = eval_auc.evaluate(pred_ctrl)
    auc_treated = eval_auc.evaluate(pred_trt)

    print(f"\n=== RÉSULTATS UPLIFT MODELS ===")
    print(f"AUC (contrôle) : {auc_control:.4f}")
    print(f"AUC (traité)   : {auc_treated:.4f}")

    mlflow.log_param("model_type", "X-Learner (2 GBT)")
    mlflow.log_metric("auc_control", auc_control)
    mlflow.log_metric("auc_treated", auc_treated)

    # Calcul uplift individuel sur TOUT le dataset
    print("-> Calcul de l'uplift individuel...")
    extract_p1 = udf(lambda v: float(v[1]), FloatType())

    all_pred_ctrl = (model_control.transform(data)
        .select("customer_id", extract_p1("probability").alias("p_churn_control")))
    all_pred_trt = (model_treated.transform(data)
        .select("customer_id", extract_p1("probability").alias("p_churn_treated")))

    uplift_df = (all_pred_ctrl
        .join(all_pred_trt, "customer_id")
        .withColumn("uplift", col("p_churn_control") - col("p_churn_treated"))
    )

    # Segments marketing
    segments = (uplift_df
        .withColumn("segment",
            when((col("p_churn_control") > 0.5) & (col("uplift") > 0.05), "Persuadable")
            .when((col("p_churn_control") <= 0.5) & (col("uplift") > 0.05), "Sure Thing")
            .when((col("p_churn_control") > 0.5) & (col("uplift") <= 0.05), "Lost Cause")
            .otherwise("Sleeping Dog")
        )
    )

    print("\n=== SEGMENTS UPLIFT ===")
    segments.groupBy("segment").count().orderBy("segment").show()

    # Sauvegarde pour Superset
    uplift_path = "/opt/delta/gold/uplift_scores"
    segments.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(uplift_path)
    print(f"   [OK] uplift_scores = {segments.count()} lignes sauvegardées")
    # Sauvegarde pour Superset (dans PostgreSQL)
    print("-> Sauvegarde des segments dans PostgreSQL pour Superset...")
    pg_url = "jdbc:postgresql://postgres:5432/churn"
    pg_props = {"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"}
    
    (segments.select("customer_id", "p_churn_control", "p_churn_treated", "uplift", "segment")
        .write
        .jdbc(url=pg_url, table="uplift_segments", mode="overwrite", properties=pg_props))
    print("   [OK] uplift_segments sauvegardé dans PostgreSQL")
print("🎯 Modèle Uplift entraîné et scores individuels sauvegardés !")