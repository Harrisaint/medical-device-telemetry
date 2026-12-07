param([ValidateRange(1, 600)][int]$TimeoutSeconds = 240)
$ErrorActionPreference = 'Stop'
$deadline = [Diagnostics.Stopwatch]::StartNew()
do {
    # The probe checks component statuses, not merely HTTP 200.
    $ready = $false
    try {
        docker compose exec -T airflow python /opt/project/healthcheck.py 2>$null
        $ready = $LASTEXITCODE -eq 0
    } catch { $ready = $false }
    if ($ready) {
        Write-Output 'PASS Airflow API, metadata database, scheduler, and DAG processor ready'
        return
    }
    if ($deadline.Elapsed.TotalSeconds -ge $TimeoutSeconds) { break }
    Start-Sleep -Seconds 2
} while ($true)
throw "Airflow was not ready within $TimeoutSeconds seconds. Inspect local Airflow logs privately."
