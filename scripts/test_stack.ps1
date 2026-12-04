$ErrorActionPreference = "Continue"
Write-Host "== Docker Compose config =="
docker compose config > $null
if ($LASTEXITCODE -eq 0) { Write-Host "OK: docker compose config" } else { Write-Host "FAIL: docker compose config" }

Write-Host "== Container status =="
docker compose ps

Write-Host "== Cassandra connectivity =="
docker compose exec -T cassandra cqlsh -e "DESCRIBE KEYSPACES;" localhost 9042

Write-Host "== Cassandra tables =="
docker compose exec -T cassandra cqlsh -e "USE ecommerce; DESCRIBE TABLES;" localhost 9042

Write-Host "== Kafka topics =="
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

Write-Host "== HDFS root =="
docker compose exec -T hdfs-namenode hdfs dfs -ls /data

Write-Host "== Trino health =="
try { (Invoke-WebRequest -UseBasicParsing http://localhost:8090/v1/info).StatusCode } catch { $_.Exception.Message }

Write-Host "== Superset health =="
try { (Invoke-WebRequest -UseBasicParsing http://localhost:8088/health).StatusCode } catch { $_.Exception.Message }
