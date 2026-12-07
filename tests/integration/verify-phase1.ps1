# Run from the project root. Recreates service containers while preserving their volumes.
param([guid]$FixtureId = [guid]::NewGuid(), [switch]$InjectFailureAfterFixtures)
$ErrorActionPreference = 'Stop'
$started = [Diagnostics.Stopwatch]::StartNew()

function Assert-DockerExit($operation) {
    if ($LASTEXITCODE -ne 0) { throw "$operation failed (exit $LASTEXITCODE)." }
}

function Invoke-KafkaTool($tool, [string[]]$arguments) {
    docker compose exec -T kafka env 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' "/opt/kafka/bin/$tool.sh" --bootstrap-server kafka:9092 @arguments
    Assert-DockerExit $tool
}

function Invoke-Sql($statement) {
    $statement | docker compose exec -T postgres sh -ec 'PGPASSWORD=$POSTGRES_PASSWORD PGUSER=$POSTGRES_USER PGDATABASE=$POSTGRES_DB exec psql -h 127.0.0.1 -XqAt -v ON_ERROR_STOP=1'
    Assert-DockerExit 'PostgreSQL SQL execution'
}

function Start-Services {
    docker compose up -d --wait --wait-timeout 120 kafka postgres
    Assert-DockerExit 'Service readiness'
}

function Initialize-TelemetryTopic {
    docker compose run --rm kafka-init
    Assert-DockerExit 'Telemetry topic initialization'
}

function Get-TelemetryTopicId {
    $description = (Invoke-KafkaTool kafka-topics @('--describe', '--topic', 'telemetry.v1')) -join "`n"
    if ($description -notmatch 'PartitionCount:\s*3\s+ReplicationFactor:\s*1\b' -or
        $description -notmatch 'TopicId:\s*(\S+)') {
        throw "Unexpected telemetry topic configuration: $description"
    }
    return $Matches[1]
}

function Assert-KafkaMessage($topic, $message) {
    $consumed = Invoke-KafkaTool kafka-console-consumer @(
        '--topic', $topic, '--partition', '0', '--offset', 'earliest', '--timeout-ms', '20000', '--max-messages', '1'
    )
    if ($consumed -cne $message) { throw "Did not receive the expected message from $topic." }
}

function Assert-SqlRow($eventId) {
    $actual = Invoke-Sql "SELECT device_id, temperature_c, motor_current_a, vibration_mm_s, procedure_id, device_status FROM telemetry_events WHERE event_id = '$eventId';"
    if ($actual -cne 'smoke-device|36.5|1.2|0.4|smoke-procedure|idle') {
        throw 'The PostgreSQL telemetry row is missing or has unexpected values.'
    }
}

docker compose config --quiet
Assert-DockerExit 'Compose configuration validation'
Write-Output 'PASS Compose configuration'

Start-Services
Initialize-TelemetryTopic
$topicId = Get-TelemetryTopicId
$quorum = (Invoke-KafkaTool kafka-metadata-quorum @('describe', '--status')) -join "`n"
if ($quorum -notmatch '(?m)^LeaderId:\s*1\s*$') { throw "Unexpected KRaft quorum status: $quorum" }
$tables = Invoke-Sql "SELECT to_regclass('public.telemetry_events'), to_regclass('public.quarantined_events');"
if ($tables -cne 'telemetry_events|quarantined_events') { throw 'Expected both initial PostgreSQL tables.' }
Write-Output 'PASS Kafka and PostgreSQL healthy; KRaft leader 1, telemetry.v1 with 3 partitions and replication factor 1, and both SQL tables'

$eventId = $FixtureId
$smokeTopic = "phase1-smoke-$eventId"
$message = "phase1-persistence-$eventId"
$verificationFailed = $false
try {
Invoke-KafkaTool kafka-topics @('--create', '--topic', $smokeTopic, '--partitions', '1', '--replication-factor', '1', '--config', 'retention.ms=3600000')
$message | docker compose exec -T kafka env 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic $smokeTopic --command-property delivery.timeout.ms=15000 --command-property request.timeout.ms=5000 --command-property max.block.ms=15000
Assert-DockerExit 'Kafka console producer'
Assert-KafkaMessage $smokeTopic $message
Write-Output 'PASS Kafka CLI produce and consume'

Invoke-Sql @"
INSERT INTO telemetry_events (event_id, device_id, event_at, temperature_c, motor_current_a,
    vibration_mm_s, procedure_id, device_status)
VALUES ('$eventId', 'smoke-device', '2026-01-01T00:00:00Z', 36.5, 1.2, 0.4, 'smoke-procedure', 'idle');
"@
Assert-SqlRow $eventId
Write-Output 'PASS PostgreSQL write and read'
if ($InjectFailureAfterFixtures) { throw 'Injected failure after fixture creation' }

$originalContainers = @(docker compose ps -q kafka postgres)
Assert-DockerExit 'Original container IDs'
docker compose down
Assert-DockerExit 'Volume-preserving Compose shutdown'
Start-Services
$newContainers = @(docker compose ps -q kafka postgres)
Assert-DockerExit 'Recreated container IDs'
if ($originalContainers.Count -ne 2 -or $newContainers.Count -ne 2 -or
    ($newContainers | Where-Object { $_ -in $originalContainers })) {
    throw 'Expected both service containers to be recreated.'
}

if ((Get-TelemetryTopicId) -cne $topicId) { throw 'Telemetry topic identity changed across recreation.' }
Assert-KafkaMessage $smokeTopic $message
Assert-SqlRow $eventId
Initialize-TelemetryTopic
if ((Get-TelemetryTopicId) -cne $topicId) { throw 'The topic initializer changed the existing topic.' }
Write-Output 'PASS recreated containers preserved the telemetry topic ID, Kafka message, and PostgreSQL row'
Write-Output 'PASS topic initialization can be rerun'
} catch {
    $verificationFailed = $true
    throw
} finally {
    # Attempt both cleanups even if one fails; never hide the original test failure.
    $cleanupErrors = @()
    try {
        Start-Services
        Invoke-KafkaTool kafka-topics @('--delete', '--if-exists', '--topic', $smokeTopic)
    } catch { $cleanupErrors += 'Kafka fixture cleanup failed' }
    try { Invoke-Sql "DELETE FROM telemetry_events WHERE event_id = '$eventId';" }
    catch { $cleanupErrors += 'PostgreSQL fixture cleanup failed' }
    if ($cleanupErrors.Count) {
        if ($verificationFailed) { Write-Warning ($cleanupErrors -join '; ') }
        else { throw ($cleanupErrors -join '; ') }
    }
}
Write-Output ('PASS Phase 1 verification completed in {0:F1}s; core services are running.' -f $started.Elapsed.TotalSeconds)
