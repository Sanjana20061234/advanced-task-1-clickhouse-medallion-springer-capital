$ErrorActionPreference = "Stop"

if (-not (Test-Path ".env")) {
    python scripts/generate_env.py
}

Write-Host "1) Starting Docker Compose stack..."
docker compose up -d --build
if ($LASTEXITCODE -ne 0) { throw "docker compose up failed" }

Write-Host "2) Bootstrapping Apache NiFi stream pipeline..."
python nifi/bootstrap_flow.py
if ($LASTEXITCODE -ne 0) { throw "NiFi bootstrap failed" }

Write-Host "3) Triggering Airflow batch DAG and waiting for completion..."
$RunId = "demo_batch_$([int][double]::Parse((Get-Date -UFormat %s)))"
docker exec medallion-airflow-scheduler airflow dags trigger batch_customer_care_to_clickhouse --run-id $RunId
if ($LASTEXITCODE -ne 0) { throw "Failed to trigger batch DAG" }

$State = "running"
for ($i = 0; $i -lt 60; $i++) {
    $JsonOut = docker exec medallion-airflow-scheduler airflow dags list-runs -d batch_customer_care_to_clickhouse -o json
    $Runs = $JsonOut | ConvertFrom-Json
    $Match = $Runs | Where-Object { $_.run_id -eq $RunId } | Select-Object -First 1
    $State = if ($Match) { $Match.state } else { "queued" }
    Write-Host "   Batch DAG state: $State"
    if ($State -eq "success") { break }
    if ($State -eq "failed") { throw "Batch DAG failed!" }
    Start-Sleep -Seconds 3
}
if ($State -ne "success") { throw "Batch DAG did not finish in time (state=$State)" }

Write-Host "4) Replaying stream split (last 20%) via replayer -> NiFi -> ClickHouse..."
$Rate = if ($env:REPLAY_RATE_EPS) { $env:REPLAY_RATE_EPS } else { "50" }
$MaxEvents = if ($env:REPLAY_MAX_EVENTS) { $env:REPLAY_MAX_EVENTS } else { "0" }
docker exec medallion-replayer python /app/replay.py --rate $Rate --max-events $MaxEvents
if ($LASTEXITCODE -ne 0) { throw "Replayer failed" }

Write-Host "5) Waiting 8s for NiFi MergeContent (5s max bin age) to flush final batch to ClickHouse..."
Start-Sleep -Seconds 8

Write-Host "6) Running dbt silver + gold models..."
docker exec medallion-airflow-scheduler dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
if ($LASTEXITCODE -ne 0) { throw "dbt run failed" }

Write-Host "7) Running full verification..."
& "$PSScriptRoot\verify.ps1"
