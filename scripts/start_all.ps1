[CmdletBinding()]
param([switch]$SkipBuild, [int]$TimeoutSeconds=240)
$ErrorActionPreference='Stop'
Push-Location (Join-Path $PSScriptRoot '..')
function Invoke-FraudCompose {
    & docker compose @args
    if ($LASTEXITCODE) { throw "Compose failed ($args). Inspect docker compose logs --tail 80" }
}
try {
    Get-Command docker | Out-Null
    docker info --format '{{.OSType}}' | ForEach-Object { if ($_ -ne 'linux') { throw 'Switch Docker Desktop to Linux containers' } }
    if ($LASTEXITCODE) { throw 'Start Docker Desktop and retry' }
    Invoke-FraudCompose config -q
    $config = docker compose config --format json | ConvertFrom-Json
    if (!$SkipBuild) { Invoke-FraudCompose build topic-init reference api frontend spark-streaming }
    Invoke-FraudCompose up -d --wait --wait-timeout 240 redis topic-init
    Invoke-FraudCompose run --rm --no-deps -T reference
    if (!(Test-Path ml/models/v1/model.ubj)) { Invoke-FraudCompose run --rm --no-deps -T ml-training }
    if (!(Test-Path ml/models/v1/evaluation.json)) { throw 'Missing v1 evaluation. Restore the matching model bundle.' }
    Invoke-FraudCompose up -d --wait --wait-timeout 240 api frontend
    $api="http://127.0.0.1:$($config.services.api.ports[0].published)"
    $web="http://127.0.0.1:$($config.services.frontend.ports[0].published)"
    $baseline=(Invoke-RestMethod "$api/metrics" -TimeoutSec 15).total
    Invoke-FraudCompose up -d --no-deps spark-streaming simulator
    $deadline=(Get-Date).AddSeconds($TimeoutSeconds)
    do {
        Start-Sleep -Seconds 3
        if ((Invoke-RestMethod "$web/api/metrics" -TimeoutSec 15).total -gt $baseline) {
            Write-Host "Live dashboard $web/analyst   API $api/docs"
            return
        }
    } while ((Get-Date) -lt $deadline)
    throw 'No fresh decisions. Check docker compose logs --tail 80 simulator spark-streaming api'
} finally { Pop-Location }
