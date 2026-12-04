FROM bitnamilegacy/spark:3.5.1

USER root
RUN install_packages curl procps python3-pip && pip install --no-cache-dir numpy

# Pre-bake Kafka + Cassandra connector jars so spark-submit starts instantly offline
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar -o /opt/bitnami/spark/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar -o /opt/bitnami/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar -o /opt/bitnami/spark/jars/kafka-clients-3.4.1.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -o /opt/bitnami/spark/jars/commons-pool2-2.11.1.jar \
 && /opt/bitnami/spark/bin/spark-submit \
      --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      --class org.apache.spark.util.VersionUtils \
      "$(ls /opt/bitnami/spark/jars/spark-core_*.jar | head -n1)" >/dev/null 2>&1 || true \
 && ls /tmp/.ivy2/jars/*.jar >/dev/null \
 && cp -n /tmp/.ivy2/jars/*.jar /opt/bitnami/spark/jars/ \
 && rm -rf /tmp/.ivy2

RUN mkdir -p /opt/spark-apps /opt/spark-checkpoints && chmod -R 777 /opt/spark-apps /opt/spark-checkpoints

COPY run_streaming.sh run_batch.sh run_evaluation.sh /opt/spark-apps/
RUN chmod +x /opt/spark-apps/run_streaming.sh /opt/spark-apps/run_batch.sh /opt/spark-apps/run_evaluation.sh || true

USER 1001
WORKDIR /opt/spark-apps
ENV PYTHONPATH=/opt/spark-apps
