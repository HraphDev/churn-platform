from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

PG_URL = "jdbc:postgresql://postgres:5432/churn" 
PG_PROPS = {"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"}

spark = (SparkSession.builder
         .appName("bronze_ingest_churn")
         .getOrCreate())

tables = ["customers", "orders", "churn_labels", "campaign_log"]

for t in tables:
    print(f"-> Lecture de la table {t} depuis Postgres...")
    df = spark.read.jdbc(url=PG_URL, table=t, properties=PG_PROPS)
    
    df = (df.withColumn("_ingested_at", current_timestamp())
            .withColumn("_source", lit(f"postgres.public.{t}")))
            
    path = f"/opt/delta/bronze/{t}"
    print(f"-> Écriture vers {path}...")
    
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").save(path))
    print(f"[OK] {t} écrit dans Bronze ({df.count()} lignes)")

print("✅ Ingestion Bronze terminée !")