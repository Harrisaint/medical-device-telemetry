# Medical Device Telemetry Data Pipeline

## Scope and workflow

- Build a reproducible, local portfolio project for learning data engineering. All device, procedure, and event data must be synthetic. Never use real patient information or imply that the simulator reproduces a proprietary device or provides clinical guidance.
- Implement incrementally. First verify Docker Compose, Kafka in KRaft mode, and PostgreSQL. Then verify the simulator, producer, validation, consumer, and integration tests before adding Airflow and Streamlit. Respect the user's approval and stop points.
- Keep changes inside this project workspace unless the user explicitly approves an external file change. Use Windows PowerShell and Docker Desktop Linux containers as the primary workflow. Provide copyable PowerShell commands and label commands that require WSL or a Linux shell.
- Explain major choices in plain language, including the failure or operational problem each choice addresses. Prefer a small number of well-understood components.

## Engineering requirements

- Use Python, Apache Kafka in KRaft mode, PostgreSQL and SQL, Pydantic, Airflow, Streamlit, Docker Compose, and Pytest. Pin compatible container image versions and Python dependencies. Resolve and verify dependencies inside the target Linux containers.
- Keep services local, use Compose health checks and named volumes for state, and ensure app startup waits for required services and initialization. Keep configuration in environment variables, document the variables in `.env.example`, and keep real `.env` files and credentials out of Git. Avoid host port publishing when the container network suffices and bind necessary host ports to loopback.
- Simulate 10 devices by default with a configurable device count and event rate, UUID event IDs, device and synthetic procedure IDs, timezone-aware UTC timestamps, temperature, motor current, vibration, and status. Document units and validation rules. Make fixtures deterministic where reproducibility matters.
- Validate incoming records and persist either canonical telemetry or a quarantine record. Use the event ID as the telemetry deduplication key and Kafka topic, partition, and offset as the quarantine deduplication key. Keep raw quarantine payloads out of normal logs.
- Use explicit Kafka offset commits after durable database writes, including quarantines. Preserve partition order during recovery and never acknowledge past an unresolved record. Log failures with useful context, bound retries, and support shutdown and replay.
- Configure the local telemetry topic with three partitions and a replication factor of one. Apply any necessary Git `safe.directory` exception per command for this repository. Keep global ownership checks enabled.
- Run Airflow aggregations and data quality checks independently of continuous ingestion. Use repeatable SQL over explicit UTC windows. Give Streamlit read-only database access and label dashboard measurements and health indicators according to what they actually observe.

## Verification and documentation

- Run relevant unit and service checks at each phase and investigate failures before advancing. Use real local Kafka and PostgreSQL for end-to-end tests covering accepted events, malformed events, duplicates, restart or replay, and database interruptions. Give integration checks bounded deadlines and isolated test data.
- Record exact commands, observed outcomes, and any unverified behavior. Report counts and timings only when measured and include the test conditions. Never fabricate benchmarks.
- In a later phase, add a configurable benchmark with at least 10,000 synthetic events alongside the correctness tests. Keep the core MVP and correctness checks independent of the benchmark.
- Maintain a README with a system diagram, setup and teardown, a demo and test workflow, troubleshooting, and engineering tradeoffs. Distinguish a normal stop that preserves state from destructive volume removal. Verify clean setup before calling the project complete.
