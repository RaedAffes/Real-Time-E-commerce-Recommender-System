param(
  [int]$K = 10,
  [double]$SplitRatio = 0.8
)

$ErrorActionPreference = "Stop"
docker compose --profile batch run --rm spark-batch bash -c "tr -d '\r' < /opt/spark-apps/run_evaluation.sh > /tmp/e.sh && bash /tmp/e.sh --k $K --split-ratio $SplitRatio --output /opt/spark-apps/evaluation_report.json"
Write-Host "Report (if generated): spark/evaluation_report.json"
