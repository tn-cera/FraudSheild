Set-Location "$PSScriptRoot\.."

Write-Host "Starting 1000 EPS load test"

& .\.venv\Scripts\python.exe -m simulator.main `
    --rate 1000 `
    --duration 60

Write-Host "Load generation completed"

docker exec fraudshield-redis redis-cli HGETALL fraudshield:telemetry
