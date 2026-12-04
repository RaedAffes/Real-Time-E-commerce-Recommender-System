param(
  [switch]$SkipBatch,
  [switch]$BatchLoop,
  [int]$BatchIntervalSeconds = 1800,
  [switch]$Build
)

$ErrorActionPreference = "Stop"

Write-Host "[run_all] Preparing .env..."
if (-not (Test-Path ".env")) { Copy-Item ".env.example" ".env" }

$missingImages = @(
  "ecom-reco-producer:latest",
  "ecom-reco-superset:latest",
  "ecom-reco-spark:latest"
) | Where-Object { -not (docker images -q $_) }

if ($Build -or $missingImages.Count -gt 0) {
  Write-Host "[run_all] Building lightweight images..."
  docker compose --profile pipeline build spark-streaming producer
  if ($LASTEXITCODE -ne 0) { throw "Image build failed (spark/producer)." }
  docker compose build superset
  if ($LASTEXITCODE -ne 0) { throw "Image build failed (superset)." }
}

Write-Host "[run_all] Starting core infrastructure (minimal RAM/CPU mode)..."
docker compose up -d --remove-orphans --wait kafka trino superset
if ($LASTEXITCODE -ne 0) { throw "Core services failed to start." }
docker compose up -d hdfs-init
if ($LASTEXITCODE -ne 0) { throw "hdfs-init failed to start." }

Write-Host "[run_all] Starting streaming pipeline (spark-streaming + producer)..."
docker compose --profile pipeline up -d spark-streaming
if ($LASTEXITCODE -ne 0) { throw "spark-streaming failed to start." }
Start-Sleep -Seconds 8
docker compose --profile pipeline up -d producer
if ($LASTEXITCODE -ne 0) { throw "producer failed to start." }

if (-not $SkipBatch) {
  Write-Host "[run_all] Waiting for streamed raw events in HDFS..."
  $ready = $false
  for ($i = 0; $i -lt 18; $i++) {
    $files = docker compose exec -T hdfs-namenode hdfs dfs -ls /data/raw/events 2>$null
    if ($files -match "event_date=") {
      $ready = $true
      break
    }
    Start-Sleep -Seconds 5
  }
  if (-not $ready) {
    Write-Host "[run_all] Warning: no raw events detected yet; running batch anyway."
  }

  if ($BatchLoop) {
    Write-Host "[run_all] Starting batch ALS in loop mode (interval ${BatchIntervalSeconds}s)..."
    docker compose --profile batch run -d --name spark-batch-loop -e BATCH_INTERVAL_SECONDS=$BatchIntervalSeconds spark-batch bash -c "tr -d '\r' < /opt/spark-apps/run_batch.sh > /tmp/r.sh && bash /tmp/r.sh loop"
  } else {
    Write-Host "[run_all] Running one-shot batch ALS..."
    docker compose --profile batch run --rm spark-batch
  }
}

Write-Host "[run_all] Status:"
docker compose --profile pipeline --profile batch ps

Write-Host ""
Write-Host "[run_all] URLs:"
Write-Host "  Superset:    http://localhost:8088  (admin/admin)"
Write-Host "  HDFS UI:     http://localhost:9870"
Write-Host "  Trino UI:    http://localhost:8090"
Write-Host ""
Write-Host "[run_all] Useful commands:"
Write-Host "  .\scripts\test_stack.ps1"
Write-Host "  .\scripts\evaluate.ps1 -K 10 -SplitRatio 0.8"
Write-Host "  .\scripts\stop.ps1"
