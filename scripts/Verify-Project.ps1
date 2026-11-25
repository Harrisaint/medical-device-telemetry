$ErrorActionPreference = 'Stop'

function Assert-Command($name) {
    if ($LASTEXITCODE -ne 0) { throw "$name failed with exit code $LASTEXITCODE" }
}

docker compose --profile airflow --profile dashboard --profile test config --quiet
Assert-Command 'Compose validation'
docker compose build producer consumer producer-tests dashboard dashboard-tests
Assert-Command 'Container builds'
powershell -NoProfile -ExecutionPolicy Bypass -File tests/integration/verify-phase1.ps1
Assert-Command 'Infrastructure persistence checks'
docker compose --profile airflow --profile dashboard up -d consumer airflow dashboard
Assert-Command 'Streaming and optional service startup'
docker compose run --rm --no-deps producer-tests
Assert-Command 'Unit tests'
docker compose run --rm --no-deps producer-tests -q -s tests/integration/test_kafka_producer.py tests/integration/test_kafka_postgres_consumer.py
Assert-Command 'Kafka and PostgreSQL integration tests'
docker compose run --rm --no-deps dashboard-tests
Assert-Command 'Dashboard integration tests'
powershell -NoProfile -ExecutionPolicy Bypass -File tests/integration/verify-airflow.ps1
Assert-Command 'Airflow acceptance checks'
Write-Output 'All project verification commands passed.'
