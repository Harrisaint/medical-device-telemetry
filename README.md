# Medical Device Telemetry Data Pipeline

A local data engineering portfolio project for streaming telemetry from simulated robotic medical devices. The default fleet has 10 devices, and all measurements and procedure IDs are fictional. The project uses no patient data.

## Verification status

The streaming pipeline, Airflow hourly workflow, and dashboard have passed live acceptance checks. An isolated 10,000-event benchmark verified 10,000 Kafka acknowledgments and 10,000 unique PostgreSQL rows. During dashboard image extraction, Docker encountered a full-disk error. After capacity recovered and Docker Desktop restarted, the builds and dashboard tests passed. Persistent volumes were preserved.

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
    P --> Airflow[Airflow hourly SQL and quality checks]
    Airflow --> Aggregates[(Hourly metrics and run audit)]
    P --> Dashboard[Streamlit read-only dashboard]
    Aggregates --> Dashboard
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

## Optional Airflow and dashboard

Initialize any missing local passwords from PowerShell. The script preserves existing nonblank values and writes only the ignored project `.env`.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Initialize-LocalEnvironment.ps1
docker compose --profile airflow --profile dashboard up -d --build airflow dashboard
```

Airflow is available at `http://localhost:8080` and Streamlit at `http://localhost:8501`. Both published ports bind to loopback. Airflow uses its standalone local launcher with LocalExecutor, two task slots, one parser, and a 2 GiB container limit. Inspect the locally generated Airflow login credentials with `docker compose logs airflow` and keep them private. The dashboard is capped at 512 MiB and reads through `telemetry_dashboard`, which has no write grants and cannot read original quarantine payloads.

The setup service applies the additive analytics migration and creates a separate `telemetry_airflow` metadata database owned by `telemetry_airflow_meta`. The task role `telemetry_airflow` can read source records and update analytics tables. The dashboard and Airflow use separate generated passwords. The original local bootstrap user remains the consumer's database user, which is a limitation of this development stack.

The hourly DAG uses half-open UTC windows `[start, end)`. Each run refreshes the three completed hours ending at its Airflow interval boundary. Accepted measurements are grouped by device event time. Invalid-event counts use quarantine ingestion time and are global because rejected payloads may have no trustworthy device identifier. Each transaction replaces its window, checks source and aggregate counts plus average/max consistency, and records success only when every check passes. Repeatable-read isolation keeps those checks on one database snapshot.

An event arriving after its event hour has closed is included by a subsequent run while that hour remains in the three-hour lookback. Older arrivals require a manual historical rerun. For example:

```powershell
docker compose exec -T airflow airflow dags test telemetry_hourly '2026-07-01T03:00:00+00:00'
```

The command processes the three hours ending at the given UTC boundary. A known-fixture acceptance run verified averages, maxima, counts, rerun stability, late arrivals, and rollback on a deliberately failed quality check. A scheduled run succeeded through the actual scheduler. Another check persisted a new Kafka event while Airflow was stopped.

The dashboard offers device and time-window filters, ingestion counts by minute, latest device readings, five-minute sensor averages, hourly aggregates, validation reasons, and the last successful aggregation timestamp. Accepted totals are all-time values for the selected device. Recent reporting uses the last five minutes of ingestion time. Quarantine remains global under device filtering. A refresh button reloads the database snapshot. Live PostgreSQL and Streamlit AppTest checks verified query results, filtering, empty data, connection failures, and denied writes and payload access.

## Benchmark and complete verification

The configurable benchmark creates a unique topic, consumer group, and temporary database. It preserves existing project data and removes only its own fixtures. Results are written to `results/benchmark.json` after successful verification. The timer includes producer startup, publication, consumer group join, database writes, and final offset confirmation. The event-to-ingestion percentiles include queueing and depend on the shared host clock. The benchmark uses one consumer and three partitions with one replica.

```powershell
docker compose build producer-tests dashboard-tests
docker compose run --rm --no-deps producer-tests
docker compose run --rm --no-deps producer-tests -q -s tests/integration/test_kafka_producer.py tests/integration/test_kafka_postgres_consumer.py
docker compose run --rm --no-deps dashboard-tests
powershell -NoProfile -ExecutionPolicy Bypass -File tests/integration/verify-airflow.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Run-Benchmark.ps1 -Count 10000 -Rate 1000 -Timeout 180
```

The Airflow check requires the optional Airflow service and the streaming consumer to be running. The Phase 1 recreate test is also available in `tests/integration/verify-phase1.ps1` and temporarily takes down the Compose services. Restart the consumer and optional services afterward.

`powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Verify-Project.ps1` runs the builds and complete regression sequence. It recreates service containers for the persistence check and preserves named volumes. Airflow needs time to finish startup before its acceptance command can connect to the execution API.

The suite includes 33 unit tests, five live Kafka/PostgreSQL tests, four producer integration tests, two dashboard tests, infrastructure persistence checks, and the Airflow acceptance script. Builds install pinned dependencies and execute `pip check`. The final run passed 33 unit tests in 0.28 seconds, all nine streaming integration tests in 74.99 seconds, and both dashboard tests in 1.67 seconds. The volume-preserving infrastructure check passed in 31.9 seconds.

The measured benchmark published and acknowledged 10,000 events and persisted 10,000 unique telemetry rows, with zero rejects, duplicates, or processing failures. Total elapsed time was **22.395 seconds**, or **446.53 events/s observed end-to-end throughput**. Publication was paced at a configured target of 1,000 events/s. Event-to-ingestion latency was **8,462.70 ms at p50** and **11,570.51 ms at p95**, including Kafka queueing. The sequential consumer's per-record database and offset commits allow backlog to accumulate during faster publication. This is one local development run and does not establish maximum capacity. The machine-readable result is [results/benchmark.json](results/benchmark.json).

The host reports an AMD Ryzen 7 7840HS processor, and Docker reports 16 logical CPUs with about 7.36 GiB available memory. This is a Windows Docker Desktop development environment. A post-benchmark Docker snapshot reported about 416.5 MiB for Kafka, 70.18 MiB for PostgreSQL, and 46.22 MiB for the dashboard. That snapshot describes approximate resident container memory after completion, and excludes benchmark process peak memory. CPU and memory vary during the run.

## Portfolio demonstration

1. Initialize `.env`, build the producer and consumer, and start the consumer using the streaming commands above.
2. Publish a finite seeded batch and inspect typed PostgreSQL rows and consumer logs.
3. Start the optional services and show device filters, ingestion history, event-time sensor trends, and successful hourly SQL results.
4. Show the isolated reliability tests for duplicate deliveries, crash recovery, database outages, and rebalance handling.
5. Run the configurable benchmark and discuss its measured counts, wall-clock throughput, and environment limits.

Stop the optional services with `docker compose stop airflow dashboard`. Stop all project services with `docker compose down`, which preserves named volumes. Rebuild images after source changes. Docker Desktop uses named volumes for Kafka, PostgreSQL, and Airflow logs. Preserve these when recovering Docker storage problems.

## Resume bullets

- Built a containerized synthetic medical-device telemetry pipeline using Python, Kafka KRaft, Pydantic, and PostgreSQL, verifying 10,000 persisted events at 446.53 events/s in a local end-to-end benchmark.
- Verified idempotent ingestion with live tests covering 100 unique events, five duplicate deliveries, three quarantined records, replay, database outages, graceful shutdown, and consumer rebalancing.
- Implemented and verified an Airflow hourly SQL workflow with UTC windows, a late-arrival lookback, idempotent aggregate refreshes, transactional quality checks, and independent streaming ingestion.

See [the interview study guide](docs/interview-guide.md) for the event walkthrough and engineering tradeoffs.

## Verified dependency versions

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
