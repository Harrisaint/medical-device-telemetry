# Verification evidence — December 7, 2026

This file separates executed checks, historical observations, and environments not yet verified. The local verification records were collected before publication; the publication follow-up below records the first hosted checks.

## Environment and isolation

- Windows PowerShell 5.1.26100.9818, Docker Desktop 4.100.1, Engine 29.9.3, Compose 5.7.1.
- AMD Ryzen 7 7840HS; Docker reports 16 CPUs and approximately 7.36 GiB memory. Benchmark manifests record exact allocation values.
- The pre-existing `medical-device-telemetry` containers were stopped at preflight. Their data, volumes, and containers were preserved.
- Initial verification used a new `mdt-verify-20261207-a` project, `.env.publication`, UI ports 18080/18501, and fresh project-scoped volumes.

## Commands executed and outcomes

From the repository root in PowerShell:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Verify-Project.ps1 -ProjectName mdt-verify-20261207-a -EnvironmentFile .env.publication -KeepRunning
```

All requested stages passed: Compose validation, container builds, infrastructure persistence, failure-path cleanup, unit tests, streaming integration tests, dashboard tests, Airflow readiness, aggregate acceptance, and independence-fixture failure cleanup. This initial run used uncommitted improvements on top of `5d1aced`; the recorded revision is the base commit, not a claim that the original commit contained these changes.

| Pytest execution | Cases | Failures/errors | Reported suite time | Evidence |
|---|---:|---:|---:|---|
| Initial unit run | 41 | 0 / 0 | 0.578 s | [JUnit](../results/mdt-verify-20261207-a/unit.xml) |
| Streaming integration | 9 | 0 / 0 | 75.441 s | [JUnit](../results/mdt-verify-20261207-a/streaming.xml) |
| Dashboard integration | 2 | 0 / 0 | 1.865 s | [JUnit](../results/mdt-verify-20261207-a/dashboard.xml) |
| Unit run after benchmark CLI regression was added | 42 | 0 / 0 | 1.145 s | [JUnit](../results/mdt-verify-20261207-a/unit-after-cli-fix.xml) |

The current inventory is **53 Pytest cases: 42 unit and 11 integration**. Counts above describe separate executions; they are not added together as distinct tests. Infrastructure/Airflow scripts are additional acceptance scenarios, not extra Pytest cases. The [step manifest](../results/mdt-verify-20261207-a/verification.json) records orchestration timings separately from Pytest timings.

The Airflow acceptance deliberately suppresses aggregate inserts to provoke a quality-check failure, then verifies rollback. `DagRun failed` during this scenario is expected. Failure-injection checks also deliberately raise after creating fixtures and verify that SQL rows/topics are removed and services restored.

Additional local checks passed: every PowerShell file parsed without syntax errors; initialization refused `.env.example` without modifying it; verification refused an existing result directory without overwriting its evidence.

## Rendered demonstration

The demo was published through Kafka twice, resulting in 2,600 accepted synthetic records across ten devices and 40 quarantines in the isolated stack. A real CLI aggregation succeeded, and an actual scheduler-driven success was visible in Airflow. Four browser screenshots were captured and visually inspected under `docs/images/`; no credential-bearing logs, login form, or personal filesystem paths are included. See [capture details](dashboard-demo.md).

## Failure investigated and fixed

The first 1,000-event benchmark smoke attempt failed before measurement with `ModuleNotFoundError: No module named 'tests'`. Direct file execution did not include `/app` in the test image import path. The image now includes `/app:/app/src`; a unit regression executes the benchmark's exact CLI file path with `--help`.

A subsequent 1,000-event smoke run passed exact-ID reconciliation: [artifact](../results/benchmarks/20261207T071613832Z/trial-1.json). Its image metadata originally grouped IDs/tags into arrays; the full 10,000-event trial manifest maps each image independently. Smoke results are not used as the headline throughput measurement.

## Clean-checkout verification

A detached local Git worktree at **`987ae69`** supplied only committed project files. It had no existing environment file or verification state. A new project, `mdt-verify-20261207-clean`, used freshly generated `.env.clean` credentials, ports 28080/28501, and new Kafka/PostgreSQL/Airflow-log volumes. The earlier demo stack was stopped; the pre-existing development stack remained untouched.

Executed from that clean worktree:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Verify-Project.ps1 -ProjectName mdt-verify-20261207-clean -EnvironmentFile .env.clean -AirflowPort 28080 -DashboardPort 28501 -KeepRunning
```

| Check | Actual outcome | Evidence |
|---|---|---|
| Unit cases | 42 passed; 0 failures/errors; 1.015 s | [JUnit](../results/mdt-verify-20261207-clean/unit.xml) |
| Streaming integration | 9 passed; 0 failures/errors; 75.159 s | [JUnit](../results/mdt-verify-20261207-clean/streaming.xml) |
| Dashboard integration | 2 passed; 0 failures/errors; 1.754 s | [JUnit](../results/mdt-verify-20261207-clean/dashboard.xml) |
| Fresh initialization and builds | Passed; target Linux dependency installs/checks succeeded | [Step manifest](../results/mdt-verify-20261207-clean/verification.json) |
| Infrastructure persistence and failure cleanup | Passed | Same manifest |
| Airflow readiness, UTC aggregation, rerun, late arrival, rollback, and ingestion independence | Passed | Same manifest |
| Deliberate independence-fixture failure cleanup | Passed | Same manifest |

The manifest records a **clean tracked worktree**, unlike the earlier development run. This verifies fresh application state from committed sources on the tested Windows host. It does not establish a cold-cache image download on a new machine or remote GitHub clone availability before publication. Docker base images/build cache were available; some dependency layers were rebuilt and downloaded again.

**Revision traceability:** after these checks, the owner approved replacing only preparation commit `987ae69` with `7ebfa6f` to remove escaped local paths from diagnostics and fix collection. The original six commits and `4892d27` were preserved. Runtime, test, dependency, Compose, and CI sources are unchanged between those preparation revisions; recorded test/benchmark revision fields remain their original observed values. See [revision mapping](../results/revision-map.json). The corrected collector was then exercised against the real isolated stack and its output checked for local credentials and escaped personal paths.

CI YAML syntax/expected jobs parsed successfully using PyYAML inside the target Airflow container. Both the dashboard runtime and dashboard test image reported `packaging==26.4`.

## Repeated 10,000-event measurements

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Run-Benchmark.ps1 -Count 10000 -Rate 1000 -Timeout 180 -Trials 3 -ProjectName mdt-verify-20261207-a -EnvironmentFile .env.publication
```

Each trial used an isolated topic, group, and PostgreSQL database; ten devices, three partitions, one replica, one sequential consumer, and seed 42. Airflow, dashboard, and the ordinary consumer were present. Results record revision `4892d27`, a dirty-worktree flag during documentation preparation, source digest, software versions, image identifiers, command, CPU/OS, and Docker allocation.

| Trial | Elapsed | Batch events/s | Insertion p50 | Insertion p95 | Missing / unexpected |
|---|---:|---:|---:|---:|---:|
| [1](../results/benchmarks/20261207T072016609Z/trial-1.json) | 22.965 s | 435.44 | 8,459.52 ms | 12,113.35 ms | 0 / 0 |
| [2](../results/benchmarks/20261207T072016609Z/trial-2.json) | 21.805 s | 458.60 | 7,210.31 ms | 10,795.10 ms | 0 / 0 |
| [3](../results/benchmarks/20261207T072016609Z/trial-3.json) | 20.848 s | 479.66 | 7,026.49 ms | 9,978.59 ms | 0 / 0 |

All three verified 10,000 broker acknowledgments, 10,000 unique SQL rows, exact UUID-set equality, 10,000 offset acknowledgments, and committed offsets matching partition ends `[3000, 3000, 4000]`. Rejected, duplicate, and processing-failure counters were zero. Median trial throughput was 458.60 events/s.

The original [historical artifact](../results/benchmark.json) remains unchanged: 22.395 s and 446.53 events/s, with insertion p50/p95 of 8,462.70/11,570.51 ms under its original field names. It did not record exact-ID equality or full environment provenance. The new range spans the old result. This is not a controlled before/after optimization experiment.

### Separate clean-checkout benchmark

After correctness verification, executed from the clean worktree:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Run-Benchmark.ps1 -Count 10000 -Rate 1000 -Timeout 180 -Trials 1 -ProjectName mdt-verify-20261207-clean -EnvironmentFile .env.clean
```

The [clean-checkout artifact](../results/benchmarks/20261207T073654753Z/trial-1.json) records revision `987ae69` and `tracked_worktree_dirty=false`. It verified 10,000 broker acknowledgments, 10,000 unique SQL rows, zero missing/unexpected IDs, matching set hashes, 10,000 offset acknowledgments, and checkpoints `[3000, 3000, 4000]`. It completed in **24.931 s, or 401.11 events/s**, with insertion p50/p95 **9,713.69/13,859.12 ms** and zero rejects/duplicates/processing failures.

This lower result is retained alongside all three earlier trials. Across the four new 10,000-event runs, observed throughput ranged from 401.11 to 479.66 events/s. They were local development measurements with uncontrolled host activity, not a controlled capacity experiment. No additional trials were run to seek a higher score.

Timing runs from producer launch to observed SQL count and committed partition checkpoints, including group join. Exact-ID hashing, shutdown, and fixture cleanup occur outside that timer. Event-to-insertion percentiles end before the database transaction commits; per-event acknowledgment latency is unmeasured. These finite batches do not establish steady-state capacity or generalize to production workloads.

## CI status and platform limits

Windows/PowerShell was verified during local preparation. The hosted Ubuntu 24.04/PowerShell Core core job subsequently [passed](https://github.com/Harrisaint/medical-device-telemetry/actions/runs/47777484405); the Airflow job is manually dispatched and its current outcome is available in [Actions](https://github.com/Harrisaint/medical-device-telemetry/actions/workflows/ci.yml). Container code executes in Linux in both designs. There is no performance gate or passing badge.

Actions are pinned to upstream release commits: [checkout v5.0.0](https://github.com/actions/checkout/commit/08c6903cd8c0fde910a37f88322edcfb5dd907a8) and [upload-artifact v4.6.2](https://github.com/actions/upload-artifact/commit/ea165f8d65b6e75b540449e92b4886f43607fa02). Diagnostics exclude Airflow standalone logs and replace known environment credentials before saving.

## Publication review

The final diagnostics collector saves only service/state/health/exit-code fields from Compose status, excluding labels with host bind-mount paths. Earlier saved diagnostics were sanitized while preserving their original status observations. A final scan includes repeated-backslash Windows paths as well as current credential values and common token/private-key patterns. Screenshots were visually reviewed. Local `.env*`, `.tools/`, and the temporary browser profile remain ignored.

The original benchmark and resource snapshot are unchanged. During local preparation, no license, GitHub remote, repository, or push was created. Publication was subsequently approved. Existing commit-author email remains in the published metadata. Both isolated verification stacks were stopped while preserving their volumes; the original development containers remain stopped and preserved.

The [machine-readable publication review](../results/publication-review.json) records the scan scope and observed outcomes. Superseded preparation objects may remain in local Git reflogs; they are not reachable through the publication branch or isolated worktree and are not included by a normal branch push.

## Publication follow-up

The approved snapshot `5f739f3` was published as `main` to the owner's empty public repository, preserving all nine approved commits. No other branch or tag was pushed. Repository description and topics were configured, and anonymous downloads of documentation, screenshots, and benchmark JSON matched their Git blob identities.

The [first hosted core run](https://github.com/Harrisaint/medical-device-telemetry/actions/runs/47776636613) failed while writing `/results/unit.xml`: Linux bind mounts retained the runner user's ownership while the test container used UID 10001. Verification now supplies the host UID/GID only for test containers on Unix. The application runtime identity remains unchanged. The [next hosted core run](https://github.com/Harrisaint/medical-device-telemetry/actions/runs/47777484405) passed.

GitHub rendering also exposed unescaped semicolons in two Mermaid sequence-message labels. Those labels were rewritten without semicolons; the diagram semantics are unchanged. The main architecture flowchart, analytics flowchart, and UTC lookback Gantt rendered successfully during the initial browser review. Current diagrams are available in [architecture](architecture.md).
