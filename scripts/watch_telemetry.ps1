$ErrorActionPreference = "Stop"

Set-Location (Split-Path $PSScriptRoot -Parent)

while ($true) {
    Write-Host ("--- " + (Get-Date -Format "s") + " ---")
    docker exec fraudshield-redis redis-cli HGETALL fraudshield:telemetry
    docker stats --no-stream --format "{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}"
    Start-Sleep -Seconds 5
}
