# Run from the project root with Airflow and the streaming consumer running.
param([guid]$RunId = [guid]::NewGuid(), [switch]$InjectFailureAfterIngestion)
$ErrorActionPreference = 'Stop'
$fixtureDb = 'phase4_' + [guid]::NewGuid().ToString('N')
& (Join-Path $PSScriptRoot '../../scripts/Wait-Airflow.ps1')

function Invoke-Sql($sql, $database = '') {
    $sql | docker compose exec -T -e "PGDATABASE=$database" postgres sh -ec 'PGPASSWORD=$POSTGRES_PASSWORD PGUSER=$POSTGRES_USER PGDATABASE=${PGDATABASE:-$POSTGRES_DB} exec psql -h 127.0.0.1 -XqAt -v ON_ERROR_STOP=1'
    if ($LASTEXITCODE -ne 0) { throw 'PostgreSQL fixture command failed' }
}

function Invoke-Dag {
    docker compose exec -T -e "TELEMETRY_DB=$fixtureDb" airflow airflow dags test telemetry_hourly '2026-07-01T03:00:00+00:00'
    if ($LASTEXITCODE -ne 0) { throw 'Airflow DAG test failed' }
}

Invoke-Sql "CREATE DATABASE $fixtureDb;"
try {
    Invoke-Sql (Get-Content -LiteralPath sql/migrations/001_initial.sql -Raw) $fixtureDb
    Invoke-Sql (Get-Content -LiteralPath sql/migrations/002_analytics.sql -Raw) $fixtureDb
    Invoke-Sql @'
GRANT SELECT ON telemetry_events, quarantined_events TO telemetry_airflow;
GRANT SELECT, INSERT, UPDATE, DELETE ON hourly_device_metrics, hourly_quarantine_counts, aggregation_runs TO telemetry_airflow;
INSERT INTO telemetry_events VALUES
 ('00000000-0000-4000-8000-000000000001', 'fixture-a', '2026-07-01 02:05Z', 30, 1, 2, 'synthetic', 'active', '2026-07-01 03:02Z'),
 ('00000000-0000-4000-8000-000000000002', 'fixture-a', '2026-07-01 02:35Z', 40, 3, 4, 'synthetic', 'active', '2026-07-01 03:03Z'),
 ('00000000-0000-4000-8000-000000000003', 'fixture-b', '2026-07-01 02:15Z', 20, 2, 3, 'synthetic', 'idle', '2026-07-01 03:04Z'),
 ('00000000-0000-4000-8000-000000000004', 'outside', '2026-07-01 07:00Z', 20, 2, 3, 'synthetic', 'idle', '2026-07-01 07:04Z');
INSERT INTO quarantined_events VALUES ('fixture', 0, 0, NULL, 'fixture rejection', '2026-07-01 02:50Z');
'@ $fixtureDb
    Invoke-Dag
    $query = "SELECT device_id, event_count, avg_temperature_c, max_temperature_c, avg_vibration_mm_s, max_vibration_mm_s, avg_motor_current_a, max_motor_current_a FROM hourly_device_metrics ORDER BY device_id;"
    $actual = (Invoke-Sql $query $fixtureDb) -join ';'
    if ($actual -ne 'fixture-a|2|35|40|3|4|2|3;fixture-b|1|20|20|3|3|2|2') { throw "Unexpected fixture results: $actual" }
    if ((Invoke-Sql 'SELECT sum(rejected_count) FROM hourly_quarantine_counts;' $fixtureDb) -ne '1') { throw 'Unexpected reject count' }
    if ((Invoke-Sql 'SELECT extract(epoch FROM window_end-window_start)::int FROM aggregation_runs;' $fixtureDb) -ne '10800') { throw 'Expected a three-hour audit window' }
    Write-Output 'PASS known per-device averages, maxima, event counts, UTC window, and quarantine count'

    Invoke-Sql "INSERT INTO telemetry_events VALUES ('00000000-0000-4000-8000-000000000005', 'fixture-a', '2026-07-01 02:25Z', 50, 5, 6, 'synthetic', 'active', '2026-07-01 03:55Z');" $fixtureDb
    Invoke-Dag
    $actual = (Invoke-Sql $query $fixtureDb) -join ';'
    if ($actual -ne 'fixture-a|3|40|50|4|6|3|5;fixture-b|1|20|20|3|3|2|2') { throw "Unexpected rerun results: $actual" }
    if ((Invoke-Sql 'SELECT count(*) FROM aggregation_runs;' $fixtureDb) -ne '1') { throw 'Rerun added a duplicate audit entry' }
    Write-Output 'PASS same-window rerun includes late telemetry with stable aggregate and audit keys'

    Invoke-Sql @'
CREATE FUNCTION fixture_skip_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
CREATE TRIGGER fixture_skip BEFORE INSERT ON hourly_device_metrics FOR EACH ROW EXECUTE FUNCTION fixture_skip_insert();
'@ $fixtureDb
    $failedRun = @(docker compose exec -T -e "TELEMETRY_DB=$fixtureDb" airflow airflow dags test telemetry_hourly '2026-07-01T03:00:00+00:00')
    if (($failedRun -join "`n") -notmatch 'Quality check failed') { throw 'Expected the DAG quality check to detect missing aggregates' }
    if (((Invoke-Sql $query $fixtureDb) -join ';') -ne $actual) { throw 'A failed quality check changed previously committed rows' }
    Write-Output 'PASS failed quality check detected and rolled back the refresh'
} finally {
    Invoke-Sql "DROP DATABASE $fixtureDb WITH (FORCE);"
}

docker compose stop airflow
if ($LASTEXITCODE -ne 0) { throw 'Could not stop Airflow for independence test' }
try {
    docker compose run --rm producer --count 1 --seed 42 --run-id $runId
    if ($LASTEXITCODE -ne 0) { throw 'Producer failed while Airflow was stopped' }
    $deadline = (Get-Date).AddSeconds(20)
    do {
        $stored = Invoke-Sql "SELECT count(*) FROM telemetry_events WHERE procedure_id LIKE 'sim-$($runId.ToString('N'))-%';"
        if ($stored -eq '1') { break }
        Start-Sleep -Milliseconds 250
    } while ((Get-Date) -lt $deadline)
    if ($stored -ne '1') { throw 'Expected streaming ingestion to continue while Airflow was stopped' }
    if ($InjectFailureAfterIngestion) { throw 'Injected failure after independence fixture ingestion' }
    Write-Output 'PASS live Kafka-to-PostgreSQL ingestion while Airflow was stopped'
} finally {
    # Stop consumption before deleting: a failed test must not race an in-flight insert.
    docker compose stop consumer
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop consumer for fixture cleanup' }
    try {
        Invoke-Sql "DELETE FROM telemetry_events WHERE procedure_id LIKE 'sim-$($runId.ToString('N'))-%';"
    } finally {
        docker compose start consumer airflow
        if ($LASTEXITCODE -ne 0) { throw 'Could not restore streaming and Airflow services' }
    }
}
& (Join-Path $PSScriptRoot '../../scripts/Wait-Airflow.ps1')
