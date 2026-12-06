FROM apache/spark:3.5.10-java17-python3

ARG SCALA=2.12
ARG SPARK=3.5.10
ARG ICEBERG=1.12.0
ARG MAVEN=https://repo1.maven.org/maven2

USER root

# Iceberg runtime + Kafka source + Postgres driver (for the Iceberg JDBC catalog).
# Baked into the image so jobs start fast and never download jars at runtime.
ADD ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_${SCALA}/${ICEBERG}/iceberg-spark-runtime-3.5_${SCALA}-${ICEBERG}.jar /opt/spark/jars/
ADD ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA}/${SPARK}/spark-sql-kafka-0-10_${SCALA}-${SPARK}.jar /opt/spark/jars/
ADD ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA}/${SPARK}/spark-token-provider-kafka-0-10_${SCALA}-${SPARK}.jar /opt/spark/jars/
ADD ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD ${MAVEN}/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar /opt/spark/jars/

RUN chmod 644 /opt/spark/jars/*.jar \
    && pip3 install --no-cache-dir pytest==8.4.2 \
    && mkdir -p /warehouse /checkpoints /opt/lakehouse \
    && chown -R spark:spark /warehouse /checkpoints

COPY docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY docker/spark/log4j2.properties /opt/spark/conf/log4j2.properties
COPY src /opt/lakehouse/src
COPY jobs /opt/lakehouse/jobs
COPY tests /opt/lakehouse/tests
COPY producer/generator.py /opt/lakehouse/producer/generator.py
COPY pyproject.toml /opt/lakehouse/pyproject.toml

ENV PYTHONPATH=/opt/lakehouse/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PATH=/opt/spark/bin:$PATH
WORKDIR /opt/lakehouse
USER spark
