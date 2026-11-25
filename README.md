# Medical Device Telemetry Data Pipeline

A local data engineering portfolio project for streaming telemetry from simulated robotic medical devices. The default fleet has 10 devices, and all measurements and procedure IDs are fictional. The project uses no patient data.

## Current architecture

```mermaid
flowchart LR
    Setup[Kafka topic initializer] --> K[Kafka in KRaft mode]
    Producer[Python simulator and producer] -->|JSON keyed by device_id| K
    K --> KV[(Kafka named volume)]
    K --> Consumer[Python consumer and Pydantic validation]
    Consumer -->|Telemetry or quarantine transaction| P[PostgreSQL]
    Consumer -->|Offset commit after database commit| K
    SQL[Initial SQL schema] --> P
    P --> PV[(PostgreSQL named volume)]
```

`telemetry.v1` starts with three partitions and one replica. Kafka and PostgreSQL share the Compose network. Their ports are available to other project containers at `kafka:9092` and `postgres:5432`. Setup and diagnostics use PowerShell and `docker compose exec` from the host.

## Start from PowerShell

From the repository root with Docker Desktop running Linux containers, create `.env` once. Run this block only when `.env` is absent.

```powershell
if (-not (Test-Path -LiteralPath .env)) {
    Copy-Item -LiteralPath .env.example -Destination .env
    notepad .env
}
```

Set `POSTGRES_PASSWORD` to a local password in `.env`, then save it. `POSTGRES_DB` and `POSTGRES_USER` default to `telemetry`. PostgreSQL uses these settings when it first initializes its volume. Changing them in `.env` after initialization does not change existing roles, databases, or passwords.

```powershell
docker compose config --quiet
docker compose up -d --wait --wait-timeout 120 kafka postgres
docker compose run --rm kafka-init
docker compose ps
```

The two long-running services should report `healthy`. `kafka-init` exits after ensuring the topic exists. `--if-not-exists` makes that command safe to run again with the same topic configuration. To inspect the topic, quorum, and database schema, run the following commands.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic telemetry.v1
docker compose exec -T kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka:9092 describe --status
'SELECT to_regclass(''public.telemetry_events''), to_regclass(''public.quarantined_events'');' | docker compose exec -T postgres sh -ec 'PGPASSWORD=$POSTGRES_PASSWORD PGUSER=$POSTGRES_USER PGDATABASE=$POSTGRES_DB exec psql -h 127.0.0.1 -X -v ON_ERROR_STOP=1'
```

Look for `PartitionCount: 3`, `ReplicationFactor: 1`, a Kafka quorum leader, and the `telemetry_events` and `quarantined_events` tables.

## Run the Phase 1 acceptance check

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File tests/integration/verify-phase1.ps1
```

The check validates Compose, waits for both services, checks the telemetry topic shape, and tests Kafka CLI delivery and a PostgreSQL insert and read. It then takes the project down and recreates the containers with the same volumes. It checks that both container IDs change while the original Kafka topic ID, smoke message, and SQL row survive. A successful run removes its test topic and row and leaves the core services running. This briefly interrupts the project stack, so run it when you can tolerate a restart.

## Generate and inspect telemetry

With `.env` configured, build the producer and run a finite batch from PowerShell. Compose waits for Kafka health and topic setup when starting the producer. Python and its dependencies run inside the image.

```powershell
docker compose build producer
docker compose run --rm producer --count 20 --rate 5 --seed 42
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic telemetry.v1 --from-beginning --max-messages 10 --timeout-ms 15000 --formatter-property print.key=true --formatter-property print.partition=true
```

The console command reads from the earliest retained Kafka offsets. Records from different partitions can appear interleaved. The console reader uses its own group, so inspecting records does not move the streaming consumer's checkpoints.

Omit `--count` to stream continuously and press **Ctrl+C** to stop a foreground run. The producer handles `SIGINT` and `SIGTERM` by stopping generation and flushing messages that are already queued. It logs a JSON summary with queued, acknowledged, failed, and outstanding counts. A delivery failure or incomplete flush yields a nonzero exit status.

| Option | What it controls |
|---|---|
| `--device-count` | Number of devices, default 10. Generation rotates through them in order, so a finite run needs at least this many events to cover the fleet. |
| `--rate` | Target events per second across all devices, default 10. |
| `--count` | Finite event count. Omit for continuous mode. |
| `--seed` | Reproduces the sequence of readings, statuses, and invalid-event choices. |
| `--invalid-rate` | Probability between 0 and 1, default 0. Intentionally injects a negative motor current while preserving JSON structure and the device key. Use an isolated test topic when testing injection. |
| `--run-id` and `--start-at` | Supply a UUID and timezone-aware ISO 8601 timestamp with a seed and the same options to reproduce event IDs, procedure IDs, and timestamps as well. Ordinary runs create a fresh UUID and use the current UTC clock. |

Reusing a run ID deliberately reuses event IDs for those event positions. For example, this publishes one reproducible event with a fixed timestamp:

```powershell
docker compose run --rm producer --count 1 --seed 42 --run-id 0e3b8832-3435-4a79-b0e9-a61eb811aada --start-at 2026-01-01T00:00:00Z
```

### Event fields

| Field | Meaning |
|---|---|
| `event_id` | UUID unique per event position within a run, derived from the run UUID. |
| `device_id` | Synthetic device identifier such as `robot-001`. This is also the Kafka message key. |
| `procedure_id` | Synthetic operation identifier shared across a group of readings from the same device. |
| `event_at` | Timezone-aware event time. The producer serializes it in UTC with `Z`. |
| `device_status` | `idle`, `active`, `warning`, or `fault`. |
| `temperature_c` | Temperature in degrees Celsius. |
| `vibration_mm_s` | Vibration velocity in millimeters per second. |
| `motor_current_a` | Motor current in amperes. |

The simulator associates higher readings with higher synthetic load. The ranges and status frequencies are demonstration choices and do not represent device specifications, clinical limits, or patient data. The schema requires finite measurements and nonnegative vibration and current. Timestamp values with explicit offsets are normalized to UTC.

### Phase 2 checks

```powershell
docker compose build producer-tests
docker compose run --rm --no-deps producer-tests
docker compose run --rm --no-deps producer-tests -q -s tests/integration/test_kafka_producer.py
```

The live tests require a healthy Kafka service. They create temporary topics, read records back from Kafka, and delete those topics after the tests. They check device coverage, keys and partitions, rate control using Kafka record timestamps, intentional invalid events, graceful shutdown, and delivery error reporting. The live rate check uses small batches. The configurable benchmark will be added in a later phase.

## Run the streaming pipeline

From the repository root in PowerShell, with `.env` configured:

```powershell
docker compose build producer consumer
docker compose up -d consumer
docker compose run --rm producer --count 20 --rate 5 --seed 42
docker compose logs --tail 30 consumer
```

The consumer stays running after the finite producer exits. Compose waits for Kafka, the telemetry topic initializer, and PostgreSQL. To run both continuously with default producer settings, use `docker compose up -d consumer producer`. Use `docker compose stop producer consumer` to stop the streaming services while retaining data and offsets.

Inspect PostgreSQL from PowerShell:

```powershell
@'
SELECT count(*) AS stored_events FROM telemetry_events;
SELECT event_id, device_id, event_at, device_status, ingested_at
FROM telemetry_events ORDER BY ingested_at DESC LIMIT 10;
SELECT source_topic, source_partition, source_offset, quarantined_at, reason
FROM quarantined_events ORDER BY quarantined_at DESC LIMIT 5;
'@ | docker compose exec -T postgres sh -ec 'PGPASSWORD=$POSTGRES_PASSWORD PGUSER=$POSTGRES_USER PGDATABASE=$POSTGRES_DB exec psql -h 127.0.0.1 -X -v ON_ERROR_STOP=1'
```

`CONSUMER_GROUP_ID` defaults to `telemetry-postgres-v1`. Kafka tracks a separate checkpoint per partition for each group. An existing group resumes at its saved checkpoints. A new group starts at the earliest retained records, which may include earlier demos. Kafka removes old records according to the topic retention settings, so this is a replay of retained history. The default initializer creates `telemetry.v1`. Create a custom topic first if overriding `KAFKA_TOPIC`.

### Processing and recovery

1. Poll one record and validate the original JSON bytes with the Pydantic event model. Normalize timezone-aware event times to UTC and use typed SQL parameters. On validation failure, store the original bytes, reason, Kafka coordinates, and quarantine time. A Kafka null value is recorded as a SQL null payload.
2. Commit one PostgreSQL transaction for each record. Duplicate event UUIDs and duplicate quarantine coordinates leave the original rows in place. PostgreSQL's uniqueness constraints enforce that rule even during concurrent writes.
3. After the database commit, synchronously commit the next Kafka offset for that partition. A failure between the two commits can replay the record. The database sees a duplicate and can then safely acknowledge it. This is at-least-once processing with idempotent writes across two systems.
4. Retry transient database errors up to three total attempts, reconnecting with 0.5-second and 1-second backoffs. An exhausted write or failed offset acknowledgment stops the consumer with a nonzero exit so it can resume from the broker checkpoint. Rebalance callbacks log ownership changes and make no offset commits. A shutdown finishes the active record, then closes the Kafka client and database connection.

Consumer summaries expose `accepted` (new telemetry rows), `duplicate` (existing telemetry or quarantine rows), `rejected` (new quarantine rows), `failed` (processing or offset failures), and `acknowledged` (successful Kafka offset commits). A database write can contribute to a storage counter and a failed acknowledgment in the same run. Quarantine bytes stay in PostgreSQL and out of normal logs.

The initial consumer uses a single database connection and one database transaction and Kafka offset commit per record. That makes the failure boundary easy to verify and adds per-record round trips. The local Kafka broker has one replica. The Phase 3 fixture measures end-to-end completion for a small, known batch and makes no maximum-throughput claim.

### Phase 3 checks

```powershell
docker compose up -d --wait kafka postgres
docker compose build producer-tests
docker compose run --rm --no-deps producer-tests
docker compose run --rm --no-deps producer-tests -q -s tests/integration/test_kafka_postgres_consumer.py
```

The live suite creates unique Kafka topics and groups and disposable PostgreSQL databases on the local server. The outage test terminates connections and disables new connections only for its fixture database. The suite removes its fixture databases and topics. It leaves the project database and named volumes in place. The batch timer starts before publishing and stops when SQL row counts and broker checkpoints match expectations.

The verified Phase 3 run on Docker Desktop observed 108 deliveries, 100 telemetry rows, five duplicate deliveries, and three quarantine rows in 4.218 seconds, including the initial consumer group join. Replay made 108 duplicate detections and left both table counts unchanged. These are correctness-test results for one local run.

## Version verification

The Phase 1 services use `apache/kafka:4.3.1` and `postgres:17.12-bookworm`. In a temporary Linux container based on `python:3.12.16-slim-bookworm`, these candidate pins installed together, imported, and passed `pip check`:

```text
confluent-kafka==2.16.2
psycopg[binary]==3.3.9
pydantic==2.12.5
streamlit==1.55.0
pytest==9.0.2
```

The pinned Kafka and Psycopg clients also connected from the Compose network and inspected the topic and queried PostgreSQL, respectively. The original Airflow `3.4.0-python3.12` image pulled, but a direct CLI invocation failed importing `typing_extensions.Sentinel`. The replacement candidate `apache/airflow:3.3.2-python3.12` reported Airflow 3.3.2 and Python 3.12.14 and passed `pip check`. Its PostgreSQL metadata setup and DAG execution are Phase 4 checks.

## Persistence and resource use

- `docker compose down` removes the containers and network while preserving the named volumes. `docker compose down --volumes` permanently removes the project volumes and their Kafka and PostgreSQL data.
- Kafka uses one process for the broker and KRaft controller roles. KRaft manages Kafka metadata itself. One replica keeps local resource use low and leaves the broker as a single point of failure. Telemetry retention is set to three days and 128 MiB per partition. Kafka deletes whole segments, so size retention is approximate.
- PostgreSQL applies `sql/migrations/001_initial.sql` when its data volume is empty. Future migrations will be applied separately to existing volumes. The initial schema defines typed telemetry, unique event IDs, and a quarantine keyed by Kafka topic, partition, and offset.
- Kafka and PostgreSQL have a combined memory limit of 1.25 GiB, excluding Docker Desktop overhead. Each streaming service is capped at 256 MiB. Kafka's Java heap is capped at 384 MiB. The topic initializer runs only during setup. Airflow and Streamlit will be added in later phases.

If startup fails, inspect `docker compose ps -a` and `docker compose logs kafka postgres`. For Git ownership errors, use a per-command exception for this project directory from the repository root.

```powershell
$repo = (Get-Location).Path.Replace('\', '/')
git -c "safe.directory=$repo" status --short --branch
```
