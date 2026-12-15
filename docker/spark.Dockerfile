FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

# Kafka source/sink for Structured Streaming, baked in so the job starts offline.
ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
# Iceberg tables (see src/iot_pipeline/lake.py) and the catalog that points at HDFS.
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar /opt/spark/jars/
COPY docker/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

COPY docker/spark-requirements.txt /tmp/requirements.txt
RUN (command -v pip3 >/dev/null || (apt-get update && apt-get install -y --no-install-recommends python3-pip && rm -rf /var/lib/apt/lists/*)) \
 && pip3 install --no-cache-dir -r /tmp/requirements.txt

COPY src/iot_pipeline /opt/app/iot_pipeline
COPY docker/run_stream.py docker/run_batch.py /opt/app/
RUN mkdir -p /checkpoints && chown -R spark:spark /checkpoints

ENV PYTHONPATH=/opt/app PYSPARK_PYTHON=python3 PYTHONWARNINGS=ignore::FutureWarning
WORKDIR /opt/app
USER spark

CMD ["/opt/spark/bin/spark-submit", "--master", "local[*]", "--driver-memory", "2g", "/opt/app/run_stream.py"]
