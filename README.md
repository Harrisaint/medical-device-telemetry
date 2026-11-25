# Medical Device Telemetry Data Pipeline

A local data engineering portfolio project for streaming synthetic telemetry from 10 simulated robotic medical devices. The simulator will use fictional measurements and procedure IDs. The project uses no patient data.

## Phase 1 infrastructure

```mermaid
flowchart LR
    Setup[Kafka topic initializer] --> K[Kafka in KRaft mode]
    K --> KV[(Kafka named volume)]
    SQL[Initial SQL schema] --> P[PostgreSQL]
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
- The steady-state services have a combined memory limit of 1.25 GiB, excluding Docker Desktop overhead. Kafka's Java heap is capped at 384 MiB. The topic initializer runs only during setup. Airflow and Streamlit will be added in later phases.

If startup fails, inspect `docker compose ps -a` and `docker compose logs kafka postgres`. For Git ownership errors, use a per-command exception for this project directory from the repository root.

```powershell
$repo = (Get-Location).Path.Replace('\', '/')
git -c "safe.directory=$repo" status --short --branch
```
