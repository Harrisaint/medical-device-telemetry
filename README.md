# Medical Device Telemetry Pipeline

A local synthetic telemetry pipeline built with Python, Kafka, PostgreSQL, Airflow, and Streamlit. It demonstrates streaming ingestion, strict validation, replay-safe storage, and independently scheduled SQL analytics.

All devices, procedures, and measurements are fictional. The system supports local data engineering experiments; it is not a clinical monitoring system or a model of a proprietary device.

## Results at a glance

- **Correctness:** 53 automated test cases (42 unit and 11 integration), with recorded clean-environment verification and [passing hosted CI](https://github.com/Harrisaint/medical-device-telemetry/actions/runs/47778257367).
- **Reconciliation:** 40,000 events across four 10,000-event benchmark trials, with exact expected/persisted event-ID sets matching and zero missing or unexpected IDs.
- **Throughput:** approximately 444 events/s as the arithmetic mean of the four trial rates (401.11–479.66 events/s). This measures finite batch completion, not maximum or steady-state capacity.

See [test evidence](docs/verification.md) and [benchmark methodology and results](#benchmark-methodology-and-results) for conditions, artifacts, and limitations.

## Engineering highlights

- **Recovery before throughput:** PostgreSQL commits before Kafka offset acknowledgment; replay is deduplicated by event UUID or quarantine delivery coordinates.
- **Real service tests:** database outages, failed acknowledgments, duplicates, replay, shutdown, and consumer rebalances are exercised against local Kafka and PostgreSQL.
- **Independent analytics:** hourly UTC SQL refreshes a three-hour lookback and rolls back on failed quality checks.
- **Read-only operations view:** event and insertion clocks are labeled explicitly; original quarantine payloads are inaccessible to the dashboard role.
- **Measured evidence:** four 10,000-event runs reconciled every expected UUID, with 401.11–479.66 events/s observed batch-completion throughput. See [benchmark evidence](#benchmark-methodology-and-results) for conditions and the original result.

![Rendered dashboard with synthetic telemetry](docs/images/dashboard-overview.png)

More views and capture instructions: [dashboard demonstration](docs/dashboard-demo.md).

## System architecture

```mermaid
flowchart LR
    S[Python simulator and producer] -->|JSON keyed by device_id| K[Kafka KRaft - 3 partitions]
    K --> C[Consumer and Pydantic validation]
    C -->|Valid events| T[(PostgreSQL telemetry)]
    C -->|Invalid records| Q[(PostgreSQL quarantine)]
    C -->|Offset acknowledgment after DB commit| K
    T --> A[Airflow hourly SQL and quality checks]
    Q --> A
    A --> H[(Hourly aggregates and run audit)]
    T --> D[Read-only Streamlit]
    H --> D
    Q -->|Reasons and timestamps only| D
```

Kafka and PostgreSQL run on the Compose network without host-published ports. Data uses named volumes; only the UI ports bind to loopback. Airflow metadata uses a separate database on the same PostgreSQL server.

[Detailed architecture](docs/architecture.md) covers the commit sequence, replay, database keys, roles, quarantine, and late arrivals. [Design decisions and engineering tradeoffs](docs/interview-guide.md) explains the recovery and operational choices.

## Technology stack

| Component | Pinned version |
|---|---|
| Python application image | 3.12.16 slim Bookworm |
| Kafka | 4.3.1, one combined KRaft broker/controller |
| PostgreSQL | 17.12 Bookworm |
| Airflow | 3.3.2, Python 3.12 image, LocalExecutor |
| Kafka client / Pydantic / Psycopg | 2.16.2 / 2.12.5 / 3.3.9 |
| Streamlit / Altair | 1.55.0 / 6.3.0 |
| Pytest | 9.0.2 |

Exact dependencies are in `requirements/`; image builds execute `pip check`. No host Python installation is needed.

## Quick start from a fresh clone

The supported local workflow is **Windows PowerShell with Docker Desktop using Linux containers**. Recorded local verification used PowerShell 5.1, Docker Desktop 4.100.1, Engine 29.9.3, and Compose 5.7.1, with 16 CPUs and about 7.36 GiB allocated to Docker. Core correctness checks have also passed on hosted Ubuntu 24.04 with PowerShell Core. Allow disk headroom for images and build cache; the complete stack includes a 2 GiB Airflow container.

From PowerShell:

```powershell
git clone https://github.com/harrisaint/medical-device-telemetry.git
Set-Location medical-device-telemetry
docker version
docker compose version
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Initialize-LocalEnvironment.ps1
docker compose --profile airflow --profile dashboard config --quiet
docker compose build producer consumer producer-tests dashboard dashboard-tests
docker compose up -d --wait --wait-timeout 120 kafka postgres
docker compose run --rm kafka-init
docker compose up -d consumer
docker compose --profile airflow --profile dashboard up -d airflow dashboard
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Wait-Airflow.ps1
```

The environment script creates ignored `.env` credentials from [.env.example](.env.example) and preserves existing nonblank values. Do not commit `.env` or print expanded Compose configuration. PostgreSQL initializes users/passwords only when its volume is empty; editing `.env` does not update an existing database account.

- Dashboard: `http://localhost:8501`
- Airflow: `http://localhost:8080`

Airflow's standalone launcher generates a local UI login. Inspect `docker compose logs airflow` privately to retrieve it; never publish those logs or credentials. UI ports can be changed with `AIRFLOW_PORT` and `DASHBOARD_PORT`.

## Demonstration workflow

Publish a small current-time batch and inspect the consumer:

```powershell
docker compose run --rm producer --count 100 --rate 20 --seed 42
docker compose logs --tail 20 consumer
```

For the sustained workload shown in the overview, publish at three paced rates with a small invalid-record probability:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Run-DashboardDemo.ps1
```

This publishes 7,200 records across ten devices at targets of 5, 10, and 15 events/s for four minutes each, with a 1% invalid-record probability. All timestamps are current and every record passes through Kafka. Select **Last 15 minutes** and press **Refresh data** after ingestion catches up. This visual demonstration is separate from performance benchmarks; repeating it adds more records. The older `Seed-Demo.ps1` remains available for event-time history, but its fast batches naturally produce insertion spikes.

To refresh completed hours immediately rather than waiting for the schedule:

```powershell
$boundary = [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:00:00+00:00')
docker compose exec -T airflow airflow dags test telemetry_hourly $boundary
```

The current incomplete hour is intentionally excluded from hourly aggregates. The UI shows insertion counts, latest readings, event-time trends, completed-hour metrics, and global rejection reasons. See [screenshots and a capture walkthrough](docs/dashboard-demo.md).

### Producer options and event contract

| Option | Purpose |
|---|---|
| `--count` | Finite count; omit to stream continuously |
| `--rate` | Total fleet pacing target in events/s; default 10 |
| `--device-count` | Fleet size; default 10 |
| `--seed` | Repeatable readings, statuses, and invalid-event selection |
| `--invalid-rate` | Probability of intentionally injecting negative motor current |
| `--run-id`, `--start-at` | Reproduce event identities and offset-aware timestamps with the same remaining options |

Records contain a UUID, synthetic device/procedure IDs, UTC event time, status, temperature in °C, vibration in mm/s, and motor current in A. Measurements must be finite; vibration/current must be nonnegative. Status is `idle`, `active`, `warning`, or `fault`. No patient information is generated. Reusing a run UUID reuses event IDs and retains the first stored values.

## Reliability and recovery semantics

The consumer validates original bytes, commits a telemetry or quarantine transaction, then synchronously acknowledges that record's next Kafka offset. If acknowledgment fails after the database commit, restart replays the record and uniqueness constraints prevent another row. This is **at-least-once processing with idempotent persistence** across two independently committed systems.

Malformed JSON, invalid UTF-8, schema violations, and null values are quarantined with original bytes, source coordinates, and a validation reason. Raw bytes stay out of normal logs. Invalid payloads and infrastructure failures are handled differently: database failures receive three bounded attempts, then ingestion exits without advancing past the unresolved record.

### Restart after a database interruption

```powershell
docker compose ps --all
docker compose logs --tail 40 consumer postgres
docker compose up -d --wait --wait-timeout 120 kafka postgres
docker compose restart consumer
docker compose logs --tail 20 consumer
```

Address the underlying database/storage/configuration problem first. If the consumer container does not exist, use `docker compose up -d consumer`. Keep the same `CONSUMER_GROUP_ID` to resume stored checkpoints. Compose does not automatically restart an exited consumer.

To replay retained data independently, use a different group:

```powershell
docker compose run --rm -e CONSUMER_GROUP_ID=telemetry-manual-replay consumer
```

Stop the foreground replay with Ctrl+C. Already stored telemetry/quarantine rows are deduplicated, and the new group leaves the original group's checkpoints intact. Kafka retention limits available history. A custom `KAFKA_TOPIC` must be created separately; the initializer creates `telemetry.v1`.

## Automated testing and CI

Run the complete suite against **new project-scoped containers and volumes**, without changing the development stack:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Verify-Project.ps1
```

The script creates an ignored `.env.verify`, chooses a new `mdt-verify-*` project name, uses UI ports 18080/18501, builds containers, verifies infrastructure persistence, runs Pytest, waits for Airflow components, and exercises acceptance and failure-cleanup scenarios. It refuses existing project containers/volumes and stops its services afterward while preserving verification volumes. Use different `-AirflowPort`/`-DashboardPort` values if occupied. `-KeepRunning` retains the running isolated stack; `-SkipAirflow` runs the lighter correctness path.

JUnit XML, a step manifest, and sanitized diagnostics are written under `results/mdt-verify-*/`. A clean-checkout verification with fresh volumes passed all stages; [its manifest](results/mdt-verify-20261207-clean/verification.json) identifies the tested revision. Airflow standalone logs are excluded from diagnostics because they contain a generated UI password. The verification wrapper isolates the container-recreation checks from development data.

The suite contains **42 unit cases and 11 integration cases**. Integration tests cover real Kafka delivery, persistence, malformed records, duplicates, replay, database interruption, acknowledgment failure, graceful shutdown, rebalances, dashboard queries, and denied permissions. Additional PowerShell checks verify volume persistence, Airflow windows/rollback, and failure-path fixture cleanup. [Recorded verification](docs/verification.md) distinguishes actual runs from unverified environments.

[GitHub Actions](.github/workflows/ci.yml) runs core checks on pushes/PRs and provides a heavier Airflow job through manual dispatch. It uses PowerShell Core on an Ubuntu runner with Linux Docker, ephemeral credentials, SHA-pinned actions, timeouts, and artifact upload. The [hosted core run](https://github.com/Harrisaint/medical-device-telemetry/actions/runs/47777484405) passed on Ubuntu with Linux containers. See [Actions](https://github.com/Harrisaint/medical-device-telemetry/actions/workflows/ci.yml) for current core and manual Airflow outcomes. Performance thresholds are not correctness gates.

## Benchmark methodology and results

Run benchmarks separately, with Kafka/PostgreSQL healthy and the test image built:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Run-Benchmark.ps1 -Count 10000 -Rate 1000 -Timeout 180 -Trials 3
```

For a running isolated verification stack, also pass its `-ProjectName` and `-EnvironmentFile`. The benchmark creates a fresh Kafka topic, group, and database for every trial and removes them afterward. It compares the exact expected/persisted UUID sets, records missing/unexpected counts and set hashes, and verifies broker delivery counts plus each partition's committed checkpoint.

New timestamped artifacts under `results/benchmarks/` include UTC time, Git revision, dirty-worktree flag, source digest, command, image IDs/digests, software versions, host CPU/OS, Docker allocation, configuration, and file-backed process logs. Existing output files are never overwritten.

| Evidence | Events | Elapsed | Observed throughput | Reconciliation |
|---|---:|---:|---:|---|
| [Original historical run](results/benchmark.json) | 10,000 | 22.395 s | 446.53 events/s | 10,000 acknowledged and unique rows; exact-ID sets not recorded |
| [New trial 1](results/benchmarks/20261207T072016609Z/trial-1.json) | 10,000 | 22.965 s | 435.44 events/s | Exact IDs match; zero missing/unexpected |
| [New trial 2](results/benchmarks/20261207T072016609Z/trial-2.json) | 10,000 | 21.805 s | 458.60 events/s | Exact IDs match; zero missing/unexpected |
| [New trial 3](results/benchmarks/20261207T072016609Z/trial-3.json) | 10,000 | 20.848 s | 479.66 events/s | Exact IDs match; zero missing/unexpected |
| [Separate clean-checkout run](results/benchmarks/20261207T073654753Z/trial-1.json) | 10,000 | 24.931 s | 401.11 events/s | Exact IDs match; clean tracked worktree |

The historical result is preserved unchanged. Its timestamp, exact revision, and image IDs were not recorded and have not been invented. New measurements and their conditions are summarized in [verification evidence](docs/verification.md).

The first three trials ran sequentially on the documented Windows/Docker allocation with Airflow, the dashboard, and the normal consumer present; their median was 458.60 events/s. They recorded a dirty worktree during development. A separate clean-checkout run recorded 401.11 events/s. All artifacts retain their conditions, revision, source digest, and image identifiers. The variation, including the lower clean-checkout result, is not evidence of a controlled performance improvement.

Throughput is **finite batch completion**, timed from producer launch through SQL count and Kafka checkpoint confirmation, including group join. It does not establish maximum or steady-state ingestion capacity. A configured 1,000 events/s is a producer pacing target, not a measured ingestion rate.

Event-to-insertion latency is `ingested_at - event_at`: it includes queueing after generation and ends before database commit. Per-event broker and offset acknowledgment latency are not instrumented. The historical p50/p95 were 8,462.70/11,570.51 ms; the original artifact calls these ingestion latency. Sequential database and offset commits allow backlog under faster publication.

## Engineering tradeoffs and known limitations

- One Kafka broker and one replica provide no broker redundancy; retention is approximately three days/128 MiB per partition.
- Per-record transactions and acknowledgments make recovery understandable but add round trips.
- Airflow refreshes the last three completed UTC hours. Older late arrivals need a historical rerun; automatic catchup is disabled.
- The bootstrap database account still performs ingestion. Airflow and dashboard have separate narrower roles.
- Schema files support initial/additive setup, not a versioned upgrade framework. PostgreSQL telemetry retention is not automated.
- Dashboard freshness is stored-data evidence, not Kafka lag or full pipeline health. Quarantine remains global under device filtering.
- Local plaintext networking, standalone Airflow, and single-host storage are development choices. This is not a production deployment.

## Troubleshooting and safe teardown

| Symptom | Check |
|---|---|
| Docker API unavailable | Start Docker Desktop and select Linux containers; retry `docker version` |
| Database authentication fails after `.env` edit | Existing volume passwords do not change automatically; restore the matching credentials |
| Airflow acceptance starts too early | Run `scripts/Wait-Airflow.ps1`; inspect Airflow logs privately if it times out |
| Dashboard empty or stale | Refresh, inspect consumer state, and check event-time window versus insertion timestamps |
| Dashboard cannot read PostgreSQL | Check PostgreSQL and rerun analytics initialization with matching credentials |
| Host UI port occupied | Set `AIRFLOW_PORT`/`DASHBOARD_PORT`, then recreate the selected UI service |
| Docker disk pressure | Inspect `docker system df`; preserve named volumes and avoid indiscriminate pruning |
| Git ownership error | Use a repository-scoped `git -c safe.directory=...` exception; keep global ownership checks enabled |

```powershell
# Normal stop: retains containers and volumes.
docker compose --profile airflow --profile dashboard stop

# Remove selected project's containers/network; retain data volumes.
docker compose --profile airflow --profile dashboard down
```

`docker compose down --volumes` permanently deletes the selected project's Kafka, PostgreSQL, and Airflow-log volumes. Use it only for disposable isolated state after confirming the project name. No project license is currently specified.
