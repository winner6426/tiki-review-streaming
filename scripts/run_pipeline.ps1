param(
    [ValidateSet('compact', 'standalone')]
    [string]$Mode = 'standalone'
)

$ErrorActionPreference = 'Stop'
$pipelineRoot = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $pipelineRoot
try {
    # Kafka UI is optional; omit it so its registry cannot block the pipeline.
    $pipelineServices = @('kafka', 'kafka-init', 'postgres', 'spark-master', 'grafana')
    if ($Mode -eq 'standalone') { $pipelineServices += 'spark-worker' }
    & docker compose up -d @pipelineServices
    if ($LASTEXITCODE -ne 0) { throw 'Could not start Docker services' }
    & docker compose exec -T spark-master python3 -m src.streaming.control start --mode $Mode
    if ($LASTEXITCODE -ne 0) { throw 'Could not start pipeline' }
    Write-Host 'Grafana: http://localhost:3000/d/tiki-sentiment'
    Write-Host 'Logs: docker compose exec spark-master tail -f /tmp/tiki-pipeline.log'
    Write-Host 'Stop: docker compose exec spark-master python3 -m src.streaming.control stop'
} finally {
    Pop-Location
}
