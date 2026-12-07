# Architecture and recovery design

This is a local learning system using synthetic device readings and fictional procedure identifiers. The simulator does not model a proprietary medical device, and measurements have no clinical interpretation.

## Components and data flow

```mermaid
flowchart LR
    S[Seeded simulator] --> P[Python Kafka producer]
    P -->|JSON keyed by device_id| K[Kafka KRaft]
    K --> C[Python consumer]
    C --> V[Pydantic validation]
    V -->|Valid| T[(telemetry_events)]
    V -->|Rejected| Q[(quarantined_events)]
    T --> A[Airflow hourly SQL]
    Q --> A
    A --> H[(Hourly aggregates and run audit)]
    T --> D[Read-only Streamlit]
    Q -->|Reasons and timestamps| D
    H --> D
```

`compose.yaml` creates one broker/controller, one PostgreSQL server, optional Airflow and dashboard services, setup jobs, and separate test images. Kafka and PostgreSQL have no published host ports. UI ports bind to loopback. Kafka data, PostgreSQL data, and Airflow logs use project-scoped named volumes.

The default `telemetry.v1` topic has three partitions and replication factor one. Keying by device ID keeps a device's records in one partition while the partition count remains fixed. There is no global ordering across partitions.

## Event contract

| Field | Contract |
|---|---|
| `event_id` | UUID5 derived from a fresh run UUID and zero-based event position |
| `device_id` | Nonblank synthetic identifier, also the Kafka key |
| `procedure_id` | Fictional identifier grouping readings from a device |
| `event_at` | Timezone-aware timestamp normalized to UTC |
| `device_status` | `idle`, `active`, `warning`, or `fault` |
| `temperature_c` | Finite temperature in degrees Celsius |
| `vibration_mm_s` | Finite, nonnegative vibration velocity in mm/s |
| `motor_current_a` | Finite, nonnegative current in amperes |

Extra fields and null characters in identifiers are rejected. Limits are data-contract rules, not clinical thresholds. A seed reproduces readings; identical wire events also require the same run UUID, start time, count, rate, and options. Reusing a run UUID deliberately reuses event identities.

Implementation: `src/telemetry/schema.py`, `simulator.py`, and `producer.py`.

## Database commit precedes Kafka acknowledgment

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as Consumer
    participant D as PostgreSQL
    K->>C: Record at partition p, offset n
    C->>C: Validate original bytes
    C->>D: Begin transaction and insert telemetry or quarantine
    D-->>C: COMMIT succeeds
    C->>K: Synchronous commit of offset n+1 for p
    K-->>C: Offset acknowledged
    C->>C: Process next record
```

The consumer disables automatic commits and automatic offset storage. It processes one record at a time, including synchronous offset acknowledgment. Rebalance callbacks only log ownership changes. A failed database write or offset commit stops processing; the consumer never advances beyond the unresolved record in that partition.

Transient database writes receive three total attempts, reconnecting after errors with 0.5-second and 1-second backoffs. Connections set connection, statement, lock, and TCP timeouts. SIGINT/SIGTERM stops polling after the active record completes. Compose does not automatically restart an exited consumer; an operator restarts it after addressing the cause.

## Replay after failed acknowledgment

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as Consumer
    participant D as PostgreSQL
    K->>C: Record n
    C->>D: Insert event UUID and commit
    D-->>C: Durable row
    C-xK: Offset acknowledgment fails
    C->>C: Exit without processing later records
    Note over K,D: Kafka checkpoint can lag the committed database write
    K->>C: Restart receives record n again
    C->>D: INSERT ... ON CONFLICT DO NOTHING
    D-->>C: Existing row retained and transaction committed
    C->>K: Commit offset n+1
    K-->>C: Acknowledged
```

PostgreSQL and Kafka commit independently. There is a failure window between the two commits, so delivery is **at least once with idempotent database persistence**. This does not implement a distributed exactly-once transaction. A repeated UUID with different measurements retains the first row; conflicting duplicate content is not separately audited.

Implementation: `src/telemetry/consumer.py` and `storage.py`. Live recovery scenarios: `tests/integration/test_kafka_postgres_consumer.py`.

## Tables and primary keys

| Table | Primary key | Contents |
|---|---|---|
| `telemetry_events` | `event_id` | Typed canonical measurements and insertion timestamp |
| `quarantined_events` | `(source_topic, source_partition, source_offset)` | Original bytes, sanitized validation reason, and quarantine timestamp |
| `hourly_device_metrics` | `(hour_start, device_id)` | Count, average, and maximum for each measurement |
| `hourly_quarantine_counts` | `hour_start` | Global reject count by quarantine insertion time |
| `aggregation_runs` | `window_end` | Window start and last successful completion |

Malformed JSON, invalid UTF-8, schema violations, and Kafka null values are persisted to quarantine before acknowledgment. A null Kafka value is stored as SQL NULL. Quarantine coordinates work even without a usable event UUID. Raw payloads are excluded from normal logs and dashboard grants. There is no automated correction/replay UI for quarantines.

Migration 001 initializes an empty PostgreSQL volume. The analytics setup applies additive migration 002. There is no versioned schema-upgrade framework; future schema changes need an explicit migration procedure for existing volumes.

## Service roles

| Role | Access |
|---|---|
| Bootstrap `POSTGRES_USER` | Administrative initialization, ingestion, and isolated test setup; broader than ingestion requires |
| `telemetry_airflow_meta` | Owns the separate `telemetry_airflow` metadata database |
| `telemetry_airflow` | Reads sources and modifies aggregate/audit tables |
| `telemetry_dashboard` | Reads telemetry and aggregates; only reason/time columns from quarantine; no application-table write grants |

The dashboard also requests read-only transactions. Tests verify denied writes and denied raw-payload reads. Separate passwords come from ignored environment files. Airflow uses a local standalone launcher; its generated UI login password must not be published.

## Hourly refresh and three-hour lookback

```mermaid
flowchart LR
    B[Hourly UTC interval end E] --> W[Window: E minus 3 hours to E]
    W --> R[Begin repeatable-read transaction]
    R --> X[Replace device and quarantine aggregates in window]
    X --> Q[Reconcile source counts and average/max consistency]
    Q -->|Pass| A[Upsert success audit and commit]
    Q -->|Fail| F[Rollback refresh and audit]
```

```mermaid
gantt
    title Example UTC lookback for a run ending at 03:00
    dateFormat YYYY-MM-DD HH:mm
    axisFormat %H:%M
    section Refreshed hours
    Hour 00 to 01 :a, 2026-07-01 00:00, 1h
    Hour 01 to 02 :b, after a, 1h
    Hour 02 to 03 :c, after b, 1h
```

Windows are half-open: `[E-3h, E)`. Accepted events use device event time; rejected records use database quarantine time because payload timestamps may be invalid. Replacing the window makes reruns idempotent. Late arrivals are picked up while their hour remains inside the lookback. Older arrivals require an explicit historical rerun. `catchup=False` and `max_active_runs=1` bound automatic work; no task retry is explicitly configured.

The quality checks compare total accepted/rejected counts and reject averages larger than maxima. They are not a complete source-to-aggregate comparison by device/hour. A deliberately suppressed insert in the acceptance test demonstrates rollback.

## Observability and limits

- Producer acknowledgments describe broker delivery. Consumer acknowledgments describe Kafka offset commits after database writes.
- `ingested_at` is evaluated during INSERT, before transaction completion. Event-to-insertion latency is not end-to-end acknowledgment latency.
- Dashboard reporting counts use recent insertion time; sensor trends use event time; aggregate freshness uses successful audit rows. These do not measure Kafka lag or complete service health.
- Single-broker Kafka has no replica redundancy. Retention is approximately three days and 128 MiB per partition, subject to segment deletion.
- Sequential per-record database/offset commits favor understandable recovery over throughput. Benchmark results measure finite batch completion, not maximum steady-state capacity.
- PostgreSQL has no automatic telemetry retention policy. Transport is plaintext on the local Compose network; this is not a production deployment.

Airflow readiness checks the component statuses in its [health endpoint](https://airflow.apache.org/docs/apache-airflow/3.3.2/administration-and-deployment/logging-monitoring/check-health.html); HTTP 200 alone does not establish component health.
