#!/bin/bash
set -euo pipefail

echo "[spark-eval] Running offline evaluation (local[1], pre-baked jars)..."
exec /opt/bitnami/spark/bin/spark-submit \
  --master "${SPARK_MASTER_URL:-local[1]}" \
  --deploy-mode client \
  --name ecom-evaluation \
  --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-480m}" \
  --conf spark.driver.extraJavaOptions="-XX:+UseG1GC -XX:ActiveProcessorCount=1 -XX:MaxGCPauseMillis=100" \
  --conf spark.sql.shuffle.partitions="${SPARK_SHUFFLE_PARTITIONS:-1}" \
  --conf spark.default.parallelism="${SPARK_PARALLELISM:-1}" \
  --conf spark.ui.enabled=false \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.hadoop.fs.defaultFS="${HDFS_NAMENODE_URI:-hdfs://hdfs-namenode:8020}" \
  --conf spark.hadoop.dfs.replication=1 \
  --conf spark.cassandra.connection.host="${CASSANDRA_HOST:-cassandra}" \
  --conf spark.cassandra.connection.port="${CASSANDRA_PORT:-9042}" \
  --conf spark.cassandra.connection.localDC="${CASSANDRA_DATACENTER:-datacenter1}" \
  --conf spark.cassandra.auth.username="${CASSANDRA_USER:-cassandra}" \
  --conf spark.cassandra.auth.password="${CASSANDRA_PASSWORD:-cassandra}" \
  /opt/spark-apps/batch/evaluate_recommendations.py "$@"
