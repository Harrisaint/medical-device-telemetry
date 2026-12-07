# Historical development notes

The six original commits are preserved. They introduced infrastructure, generation, ingestion, analytics, dashboard, and benchmark evidence incrementally, ending at `5d1aced`.

## Original observations

- The original 10,000-event run is retained unchanged at `results/benchmark.json`. It reported 22.395 seconds, 446.53 events/s, and 10,000 unique rows. It did not record exact-ID reconciliation, run timestamp, code revision, or image identifiers. Do not infer those fields retroactively.
- The original README reported 33 unit cases, nine streaming integration cases, and two dashboard cases passing. Those historical reports are distinct from newly generated JUnit evidence.
- A dashboard image extraction encountered a full Docker disk; after capacity recovered and Docker Desktop restarted, the original builds and dashboard tests passed. Volumes were preserved. This was an environment incident, not a benchmark condition established by the artifact.
- An attempted Airflow `3.4.0-python3.12` image invocation failed importing `typing_extensions.Sentinel`. Development selected `3.3.2-python3.12` instead. This is a historical observation, not a current compatibility assessment of other Airflow releases.

## Evidence policy

New benchmarks use timestamped directories under `results/benchmarks/`; the original artifact is never overwritten. New correctness runs save JUnit XML and a step manifest under `results/mdt-verify-*/`. Records state the revision and whether code was uncommitted. A local pass does not imply that GitHub Actions has run successfully.
