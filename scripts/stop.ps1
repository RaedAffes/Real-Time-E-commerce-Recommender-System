$ErrorActionPreference = "Stop"
Write-Host "[stop] Stopping containers (volumes preserved)..."
docker compose --profile pipeline --profile batch down --remove-orphans
docker compose ps
