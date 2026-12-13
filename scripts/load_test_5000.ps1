$ErrorActionPreference = "Stop"

Set-Location (Split-Path $PSScriptRoot -Parent)

Write-Host "Starting 5000 EPS load test for 600 seconds"

& .\.venv\Scripts\python.exe -m simulator.main `
    --rate 5000 `
    --duration 600

$snapshot = docker exec fraudshield-redis redis-cli HGETALL fraudshield:telemetry
$snapshot | Out-File "docs/evidence/benchmark_5000.txt" -Encoding utf8
Write-Host "Telemetry snapshot written to docs/evidence/benchmark_5000.txt"
