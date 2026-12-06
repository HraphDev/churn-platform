# docker/spark/Dockerfile
FROM bitnami/spark:3.5

USER root

# Delta Lake 3.0.0 (compatible Spark 3.5)
RUN curl -fsSL -o /opt/bitnami/spark/jars/delta-storage-3.0.0.jar \
        https://repo1.maven.org/maven2/io/delta/delta-storage/3.0.0/delta-storage-3.0.0.jar && \
    curl -fsSL -o /opt/bitnami/spark/jars/delta-spark_2.12-3.0.0.jar \
        https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.0.0/delta-spark_2.12-3.0.0.jar && \
    curl -fsSL -o /opt/bitnami/spark/jars/postgresql-42.6.0.jar \
        https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar && \
    curl -fsSL -o /opt/bitnami/spark/jars/kafka-clients-3.5.1.jar \
        https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar

# Connecteurs Kafka pour Spark Structured Streaming
RUN curl -fsSL -o /opt/bitnami/spark/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL -o /opt/bitnami/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
        https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL -o /opt/bitnami/spark/jars/commons-pool2-2.12.0.jar \
        https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar

# Copie la config Delta par défaut
COPY spark-defaults.conf /opt/bitnami/spark/conf/spark-defaults.conf

USER 1001