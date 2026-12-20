# CloudOpt image: JupyterLab, Spark master/worker and batch/streaming jobs.
# PySpark 4.2.0 ships Hadoop 3.5.0, so hadoop-aws must be 3.5.0 too.
# Delta Lake 4.5.0 publishes a build for Spark 4.2 (delta-spark_4.2_2.13).
FROM eclipse-temurin:21.0.13_9-jre-noble AS java

FROM python:3.12.16-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    JAVA_HOME=/opt/java/openjdk \
    SPARK_CONF_DIR=/opt/spark/conf

# Java 21 is copied from the Temurin image rather than installed with apt, so
# the build needs no Debian mirror and the JRE version is pinned.
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV PATH=/opt/java/openjdk/bin:${PATH}

# requirements-dev.txt (pytest, jsonschema) lets the tests run inside the container.
COPY --chmod=644 requirements.txt requirements-dev.txt /tmp/
RUN python -m pip install --upgrade pip \
    && python -m pip install -r /tmp/requirements.txt -r /tmp/requirements-dev.txt

# Bake the Delta, S3A and PostgreSQL JDBC jars into PySpark so that the driver, the
# workers and Airflow-submitted jobs run offline with identical versions. The JDBC
# driver loads the Gold tables into PostgreSQL (04b_load_gold_postgres.py); the Kafka
# source and sink serve Structured Streaming (phase 6, 06c_stream_predict.py).
ARG SPARK_PACKAGES=io.delta:delta-spark_4.2_2.13:4.5.0,org.apache.hadoop:hadoop-aws:3.5.0,org.postgresql:postgresql:42.7.15,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0
COPY --chmod=644 docker/spark/install_jars.py /tmp/install_jars.py
RUN python /tmp/install_jars.py "${SPARK_PACKAGES}" && rm /tmp/install_jars.py

ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark \
    PATH=/usr/local/lib/python3.12/site-packages/pyspark/bin:/usr/local/lib/python3.12/site-packages/pyspark/sbin:${PATH} \
    PYTHONPATH=/workspace/src

COPY --chmod=644 docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

WORKDIR /workspace

EXPOSE 8888

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root"]
