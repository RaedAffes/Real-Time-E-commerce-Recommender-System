$ErrorActionPreference = "Stop"
Write-Host "[start_pipeline] Starting streaming pipeline (spark-streaming + producer)..."
docker compose --profile pipeline up -d spark-streaming
docker compose --profile pipeline up -d producer
docker compose --profile pipeline ps
Write-Host "[start_pipeline] Follow logs: docker compose --profile pipeline logs -f spark-streaming producer"
