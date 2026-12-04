#!/bin/bash
set -euo pipefail

echo "[hdfs-init] Waiting for HDFS namenode..."
until hdfs dfs -ls / >/dev/null 2>&1; do
  sleep 3
done

echo "[hdfs-init] Creating HDFS directories..."
hdfs dfs -mkdir -p /data/raw/events
hdfs dfs -mkdir -p /data/processed/interactions
hdfs dfs -mkdir -p /data/processed/aggregates
hdfs dfs -mkdir -p /data/recommendations
hdfs dfs -mkdir -p /data/checkpoints/streaming
hdfs dfs -mkdir -p /data/checkpoints/batch
hdfs dfs -chmod -R 777 /data || true

echo "[hdfs-init] HDFS layout:"
hdfs dfs -ls -R /data || true
echo "[hdfs-init] Done."
