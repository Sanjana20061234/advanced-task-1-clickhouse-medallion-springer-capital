$ErrorActionPreference = "Stop"

# Load .env variables into current process
if (Test-Path ".env") {
    Get-Content ".env" | ForEach-Object {
        $line = $_.Trim()
        if ($line -and -not $line.StartsWith("#") -and $line.Contains("=")) {
            $parts = $line.Split("=", 2)
            [Environment]::SetEnvironmentVariable($parts[0].Trim(), $parts[1].Trim(), "Process")
        }
    }
}

$ChUser = if ($env:CLICKHOUSE_USER) { $env:CLICKHOUSE_USER } else { "ch_admin" }
$ChPass = $env:CLICKHOUSE_PASSWORD

function Invoke-ChQuery([string]$Query) {
    $out = docker exec medallion-clickhouse clickhouse-client --user $ChUser --password $ChPass --query $Query
    if ($LASTEXITCODE -ne 0) {
        throw "ClickHouse query failed: $Query"
    }
    return ($out | Out-String).Trim()
}

Write-Host "=== 1. Medallion Layer Counts ==="
$BronzeBatch = [int](Invoke-ChQuery "SELECT count() FROM bronze.emails_batch")
$BronzeStream = [int](Invoke-ChQuery "SELECT count() FROM bronze.emails_stream")
$SilverCount = [int](Invoke-ChQuery "SELECT count() FROM silver.emails FINAL")
$SilverDistinct = [int](Invoke-ChQuery "SELECT uniqExact(email_key) FROM silver.emails FINAL")
$SilverRejected = [int](Invoke-ChQuery "SELECT count() FROM silver.emails_rejected")
$GoldDaily = [int](Invoke-ChQuery "SELECT count() FROM gold.daily_email_volume")
$GoldProd = [int](Invoke-ChQuery "SELECT count() FROM gold.product_satisfaction")
$GoldType = [int](Invoke-ChQuery "SELECT count() FROM gold.email_type_breakdown")
$GoldThread = [int](Invoke-ChQuery "SELECT count() FROM gold.thread_summary")
$GoldHealth = [int](Invoke-ChQuery "SELECT count() FROM gold.pipeline_health")

Write-Host "bronze.emails_batch:        $BronzeBatch"
Write-Host "bronze.emails_stream:       $BronzeStream"
Write-Host "silver.emails (FINAL):      $SilverCount (distinct email_key=$SilverDistinct)"
Write-Host "silver.emails_rejected:     $SilverRejected"
Write-Host "gold.daily_email_volume:    $GoldDaily"
Write-Host "gold.product_satisfaction:  $GoldProd"
Write-Host "gold.email_type_breakdown:  $GoldType"
Write-Host "gold.thread_summary:        $GoldThread"
Write-Host "gold.pipeline_health:       $GoldHealth"

Write-Host "`n=== 2. Silver Counts Per Source ==="
Invoke-ChQuery "SELECT _source, count() AS rows FROM silver.emails FINAL GROUP BY _source ORDER BY _source FORMAT PrettyCompact"

Write-Host "`n=== 3. Gold: product_satisfaction ==="
Invoke-ChQuery "SELECT * FROM gold.product_satisfaction FORMAT PrettyCompact"

Write-Host "`n=== 4. Gold: email_type_breakdown ==="
Invoke-ChQuery "SELECT * FROM gold.email_type_breakdown FORMAT PrettyCompact"

Write-Host "`n=== 5. Gold: pipeline_health ==="
Invoke-ChQuery "SELECT * FROM gold.pipeline_health ORDER BY layer, _source FORMAT PrettyCompact"

Write-Host "`n=== 6. Consistency Assertions ==="
if ($SilverCount -le 0) {
    Write-Error "FAIL: silver.emails is empty."
    exit 1
}
if ($SilverCount -ne $SilverDistinct) {
    Write-Error "FAIL: silver.emails row count ($SilverCount) != distinct email_key ($SilverDistinct)."
    exit 1
}
if ($BronzeBatch -le 0 -or $BronzeStream -le 0) {
    Write-Error "FAIL: Both bronze.emails_batch ($BronzeBatch) and bronze.emails_stream ($BronzeStream) must be non-zero."
    exit 1
}

$GoldVolSum = [int](Invoke-ChQuery "SELECT sum(email_count) FROM gold.daily_email_volume")
if ($GoldVolSum -ne $SilverCount) {
    Write-Error "FAIL: sum(gold.daily_email_volume.email_count)=$GoldVolSum != silver.emails=$SilverCount"
    exit 1
}

Write-Host "Running dbt test suite..."
docker exec medallion-airflow-scheduler dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
if ($LASTEXITCODE -ne 0) {
    Write-Error "FAIL: dbt test failed."
    exit 1
}

Write-Host "`nALL VERIFICATION CHECKS PASSED."
