$ErrorActionPreference = "Stop"
Write-Host "[start_core] Creating .env from .env.example if missing..."
if (-not (Test-Path ".env")) { Copy-Item ".env.example" ".env" }

Write-Host "[start_core] Starting core infrastructure (Kafka, HDFS, Cassandra, Trino, Superset)..."
docker compose up -d --remove-orphans --wait kafka trino superset
if ($LASTEXITCODE -ne 0) { throw "Core services failed to start." }
docker compose up -d hdfs-init
if ($LASTEXITCODE -ne 0) { throw "hdfs-init failed to start." }

Write-Host "[start_core] Current status:"
docker compose ps
Write-Host "[start_core] UIs: Superset http://localhost:8088  HDFS http://localhost:9870  Trino http://localhost:8090"
