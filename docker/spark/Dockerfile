FROM apache/spark:3.5.1

USER root

# Installation de Python
RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    ln -s /usr/bin/python3 /usr/bin/python

# Toutes les dépendances de base (sans Jupyter)
RUN pip3 install --no-cache-dir \
    pandas==2.0.3 \
    numpy==1.24.4 \
    psycopg2-binary==2.9.9 \
    ipython==8.12.3 \
    pydantic==1.10.13 \
    sqlalchemy==2.0.29 \
    typing-extensions==4.5.0 \
    jsonpointer==2.4 \
    jsonpatch==1.33 \
    jsonschema==4.17.3 \
    altair==4.2.2 \
    colorama==0.4.6 \
    cryptography==41.0.7 \
    jinja2==3.1.2 \
    makefun==1.15.1 \
    marshmallow==3.20.1 \
    mistune==2.0.5 \
    nbformat==5.9.2 \
    packaging==23.2 \
    pyparsing==3.1.1 \
    python-dateutil==2.8.2 \
    pytz==2023.3 \
    requests==2.31.0 \
    ruamel.yaml==0.17.17 \
    scipy==1.10.1 \
    tqdm==4.66.1 \
    tzlocal==5.2 \
    urllib3==2.0.7 \
    traitlets==5.14.1 \
    six==1.16.0 \
    attrs==23.1.0 \
    pydantic-core==2.10.1

# Great Expectations SANS ses dépendances lourdes (Jupyter)
RUN pip3 install --no-cache-dir --no-deps great_expectations==0.17.23
# MLflow pour le tracking
RUN pip3 install --no-cache-dir mlflow==2.11.3
# Delta Lake 3.0.0 + connecteurs Postgres et Kafka
RUN curl -fsSL -o /opt/spark/jars/delta-storage-3.0.0.jar https://repo1.maven.org/maven2/io/delta/delta-storage/3.0.0/delta-storage-3.0.0.jar && \
    curl -fsSL -o /opt/spark/jars/delta-spark_2.12-3.0.0.jar https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.0.0/delta-spark_2.12-3.0.0.jar && \
    curl -fsSL -o /opt/spark/jars/postgresql-42.6.0.jar https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar && \
    curl -fsSL -o /opt/spark/jars/kafka-clients-3.5.1.jar https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar && \
    curl -fsSL -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar && \
    curl -fsSL -o /opt/spark/jars/commons-pool2-2.12.0.jar https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark