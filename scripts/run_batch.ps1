param(
  [string]$Mode = "once",
  [int]$IntervalSeconds = 1800
)

$ErrorActionPreference = "Stop"
if ($Mode -eq "loop") {
  Write-Host "[run_batch] Starting batch ALS in loop mode (interval ${IntervalSeconds}s)..."
  docker compose --profile batch run -d --name spark-batch-loop -e BATCH_INTERVAL_SECONDS=$IntervalSeconds spark-batch bash -c "tr -d '\r' < /opt/spark-apps/run_batch.sh > /tmp/r.sh && bash /tmp/r.sh loop"
} else {
  Write-Host "[run_batch] Running one-shot ALS batch..."
  docker compose --profile batch run --rm spark-batch
}
docker compose --profile pipeline --profile batch ps
