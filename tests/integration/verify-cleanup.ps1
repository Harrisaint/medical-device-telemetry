# Run only in the isolated verification stack; deliberately fail after creating fixtures.
param([switch]$IncludeAirflow)
$ErrorActionPreference = 'Stop'
function Invoke-Sql($query) {
    $query | docker compose exec -T postgres sh -ec 'PGPASSWORD=$POSTGRES_PASSWORD PGUSER=$POSTGRES_USER PGDATABASE=$POSTGRES_DB exec psql -h 127.0.0.1 -XqAt -v ON_ERROR_STOP=1'
    if ($LASTEXITCODE -ne 0) { throw 'Cleanup regression SQL failed' }
}
$id = [guid]::NewGuid()
$failedAsExpected = $false
try { & (Join-Path $PSScriptRoot 'verify-phase1.ps1') -FixtureId $id -InjectFailureAfterFixtures }
catch {
    if ($_ -notmatch 'Injected failure after fixture creation') { throw }
    $failedAsExpected = $true
}
if (-not $failedAsExpected) { throw 'Expected infrastructure failure injection' }
if ((Invoke-Sql "SELECT count(*) FROM telemetry_events WHERE event_id = '$id';") -ne '0') { throw 'Leaked infrastructure row' }
$topics = @(docker compose exec -T kafka env 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list)
if ($LASTEXITCODE -ne 0 -or $topics -contains "phase1-smoke-$id") { throw 'Leaked infrastructure topic' }
Write-Output 'PASS failure-path topic and SQL row cleanup'
if ($IncludeAirflow) {
    docker compose --profile airflow --profile dashboard up -d consumer airflow dashboard
    if ($LASTEXITCODE -ne 0) { throw 'Could not restore services after infrastructure regression' }
    $run = [guid]::NewGuid()
    $failedAsExpected = $false
    try { & (Join-Path $PSScriptRoot 'verify-airflow.ps1') -RunId $run -InjectFailureAfterIngestion }
    catch {
        if ($_ -notmatch 'Injected failure after independence fixture ingestion') { throw }
        $failedAsExpected = $true
    }
    if (-not $failedAsExpected) { throw 'Expected independence failure injection' }
    if ((Invoke-Sql "SELECT count(*) FROM telemetry_events WHERE procedure_id LIKE 'sim-$($run.ToString('N'))-%';") -ne '0') { throw 'Leaked independence row' }
    Write-Output 'PASS failure-path independence fixture cleanup and service recovery'
}
