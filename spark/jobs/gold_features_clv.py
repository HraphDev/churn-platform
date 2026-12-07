from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, datediff, current_date, max as spark_max, count, sum as spark_sum,
    avg, when, lit, round as spark_round
)

spark = (SparkSession.builder
         .appName("gold_features_clv")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SILVER = "/opt/delta/silver"
GOLD = "/opt/delta/gold"

print("-> Chargement des données Silver...")
customers = spark.read.format("delta").load(f"{SILVER}/customers")
orders = spark.read.format("delta").load(f"{SILVER}/orders")
labels = spark.read.format("delta").load(f"{SILVER}/churn_labels")
campaigns = spark.read.format("delta").load(f"{SILVER}/campaign_log")

print("-> Calcul des features client (RFM & CLV)...")
# On prend la date max des commandes comme date de référence
ref_date = orders.agg(spark_max("order_date")).collect()[0][0]

# Agrégation des commandes par client
order_stats = (orders
    .groupBy("customer_id")
    .agg(
        datediff(lit(ref_date), spark_max("order_date")).alias("recency_days"),
        count("order_id").alias("frequency"),
        spark_sum("amount").alias("monetary_total"),
        avg("amount").alias("avg_order_value"),
        spark_sum("n_complaints").alias("total_complaints")
    )
)

# Jointure avec les clients
# Jointure avec les clients
gold_df = (customers
    .join(order_stats, "customer_id", "left")
    .join(labels, "customer_id", "left")
    .fillna(0, subset=["recency_days", "frequency", "monetary_total", "avg_order_value", "total_complaints"])
    .select(
        # On sélectionne STRICTEMENT les colonnes dont on a besoin
        "customer_id", 
        "tenure_months", 
        "satisfaction_score", 
        "recency_days", 
        "frequency", 
        "monetary_total", 
        "avg_order_value", 
        "total_complaints",
        col("churn_30d").cast("int").alias("churn_30d")
    )
    # Calcul simplifié de la CLV (Customer Lifetime Value)
    .withColumn("clv", spark_round(col("avg_order_value") * col("frequency") * 12, 2))
    .withColumn("_gold_ts", current_date())
)

print("-> Écriture de la table Gold : customer_features")
(gold_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{GOLD}/customer_features"))
print(f"   [OK] customer_features = {gold_df.count()} lignes")

print("-> Analyse d'uplift (Groupe Traité vs Contrôle)...")
# On calcule l'uplift moyen (taux de churn des non-traités - taux de churn des traités)
uplift_df = (campaigns
    .groupBy("treatment")
    .agg(
        count("customer_id").alias("nb_clients"),
        avg("churn_30d_after").alias("churn_rate")
    )
)
uplift_df.show()

# On croise avec les features clients pour préparer le ML
# On sélectionne STRICTEMENT les colonnes nécessaires pour éviter l'OOM
campaign_features = (campaigns
    .join(gold_df.select("customer_id", "clv", "recency_days", "frequency", "monetary_total"), "customer_id", "inner")
    .select("customer_id", "treatment", "churn_30d_after", "clv", "recency_days", "frequency", "monetary_total")
)

print("-> Écriture de la table Gold : uplift_features")
(campaign_features.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{GOLD}/uplift_features"))
print(f"   [OK] uplift_features = {campaign_features.count()} lignes")

print("🥇 Couche Gold terminée !")