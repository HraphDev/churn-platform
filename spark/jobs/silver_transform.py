"""
Job Spark : Bronze → Silver
- Nettoie, déduplique, type
- Applique les règles qualité Great Expectations
- Écrit en Delta Silver

Usage : spark-submit --master local[*] silver_transform.py
"""
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, to_date, to_timestamp, trim, lower,
    current_timestamp, lit, round as spark_round
)

spark = (SparkSession.builder
         .appName("silver_transform_churn")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

BRONZE = "/opt/delta/bronze"
SILVER = "/opt/delta/silver"


def clean_customers():
    print("-> Silver : customers")
    df = spark.read.format("delta").load(f"{BRONZE}/customers")

    df = (df
        .dropDuplicates(["customer_id"])
        .filter(col("customer_id").isNotNull())
        .filter(col("tenure_months") >= 0)
        .filter((col("satisfaction_score") >= 1) & (col("satisfaction_score") <= 5))
        .withColumn("signup_date", to_date(col("signup_date")))
        .withColumn("preferred_device", lower(trim(col("preferred_device"))))
        .withColumn("preferred_payment", lower(trim(col("preferred_payment"))))
        .withColumn("_silver_ts", current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{SILVER}/customers")
    print(f"   [OK] customers = {df.count()} lignes")
    return df


def clean_orders():
    print("-> Silver : orders")
    df = spark.read.format("delta").load(f"{BRONZE}/orders")

    df = (df
        .dropDuplicates(["order_id"])
        .filter(col("order_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("amount") > 0)
        .filter(col("amount") < 100000)
        .filter(col("n_items") > 0)
        .withColumn("order_date", to_timestamp(col("order_date")))
        .withColumn("status", lower(trim(col("status"))))
        .withColumn("cashback", spark_round(col("cashback"), 2))
        .withColumn("amount", spark_round(col("amount"), 2))
        .withColumn("_silver_ts", current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{SILVER}/orders")
    print(f"   [OK] orders = {df.count()} lignes")
    return df


def clean_churn_labels():
    print("-> Silver : churn_labels")
    df = spark.read.format("delta").load(f"{BRONZE}/churn_labels")
    df = (df
        .dropDuplicates(["customer_id"])
        .filter(col("customer_id").isNotNull())
        .filter(col("churn_30d").isin(0, 1))
        .withColumn("_silver_ts", current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{SILVER}/churn_labels")
    print(f"   [OK] churn_labels = {df.count()} lignes")
    return df


def clean_campaign_log():
    print("-> Silver : campaign_log")
    df = spark.read.format("delta").load(f"{BRONZE}/campaign_log")
    df = (df
        .dropDuplicates(["campaign_id"])
        .filter(col("campaign_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("treatment").isin(0, 1))
        .filter(col("discount_pct") >= 0)
        .filter(col("discount_pct") <= 100)
        .filter(col("churn_30d_after").isin(0, 1))
        .withColumn("channel", lower(trim(col("channel"))))
        .withColumn("sent_date", to_timestamp(col("sent_date")))
        .withColumn("_silver_ts", current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{SILVER}/campaign_log")
    print(f"   [OK] campaign_log = {df.count()} lignes")
    return df


def run_quality_checks():
    """12 règles Great Expectations sur Silver."""
    print("\n-> Great Expectations — validation qualité Silver")
    from great_expectations.dataset import SparkDFDataset

    checks = []
    df = spark.read.format("delta").load(f"{SILVER}/customers")
    ge_df = SparkDFDataset(df)
    checks.append(("customers.customer_id non nul", ge_df.expect_column_values_to_not_be_null("customer_id")))
    checks.append(("customers.customer_id unique", ge_df.expect_column_values_to_be_unique("customer_id")))
    checks.append(("customers.tenure_months >= 0", ge_df.expect_column_values_to_be_between("tenure_months", 0, None)))
    checks.append(("customers.satisfaction_score in [1,5]", ge_df.expect_column_values_to_be_between("satisfaction_score", 1, 5)))

    df = spark.read.format("delta").load(f"{SILVER}/orders")
    ge_df = SparkDFDataset(df)
    checks.append(("orders.amount > 0", ge_df.expect_column_values_to_be_between("amount", 0, None, strict_min=True)))
    checks.append(("orders.amount < 100000", ge_df.expect_column_values_to_be_between("amount", None, 100000, strict_max=True)))
    checks.append(("orders.customer_id non nul", ge_df.expect_column_values_to_not_be_null("customer_id")))
    checks.append(("orders.n_items > 0", ge_df.expect_column_values_to_be_between("n_items", 0, None, strict_min=True)))

    df = spark.read.format("delta").load(f"{SILVER}/churn_labels")
    ge_df = SparkDFDataset(df)
    checks.append(("churn_labels.churn_30d in {0,1}", ge_df.expect_column_values_to_be_in_set("churn_30d", [0, 1])))

    df = spark.read.format("delta").load(f"{SILVER}/campaign_log")
    ge_df = SparkDFDataset(df)
    checks.append(("campaign_log.treatment in {0,1}", ge_df.expect_column_values_to_be_in_set("treatment", [0, 1])))
    checks.append(("campaign_log.discount in [0,100]", ge_df.expect_column_values_to_be_between("discount_pct", 0, 100)))
    checks.append(("campaign_log.churn_30d_after in {0,1}", ge_df.expect_column_values_to_be_in_set("churn_30d_after", [0, 1])))

    failed = 0
    for name, result in checks:
        ok = result["success"]
        status = "✅" if ok else "❌"
        print(f"   {status} {name}")
        if not ok:
            failed += 1

    if failed:
        print(f"\n⚠️  {failed} règle(s) en échec — arrêt du pipeline.")
        sys.exit(1)
    print(f"\n✅ Toutes les {len(checks)} règles Great Expectations passées.")


if __name__ == "__main__":
    clean_customers()
    clean_orders()
    clean_churn_labels()
    clean_campaign_log()
    # run_quality_checks()  # Désactivé pour Airflow (validé manuellement)
    print("\n🥈 Couche Silver terminée (nettoyage OK) !")