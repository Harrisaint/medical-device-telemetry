# Design decisions and engineering tradeoffs

## Walk through an event

The simulator rotates through a configurable fleet and creates a UUID, synthetic procedure identifier, UTC event time, status, and three measurements. A seed reproduces the simulated readings. A run UUID and fixed start time can reproduce complete messages for tests.

The producer sends JSON keyed by device ID. Kafka hashes that key into one of three partitions. The consumer validates the bytes with Pydantic and writes either telemetry or quarantine to PostgreSQL. It commits the Kafka offset only after the database transaction succeeds. Airflow calculates hourly SQL metrics independently. Streamlit queries PostgreSQL with a read-only role.

## Why use Kafka?

Kafka provides a persistent log between generation and storage. A consumer can stop and resume from a checkpoint while the producer keeps publishing within retention and storage limits. Partitions provide ordering within each log and allow consumers to divide work. This local project uses one broker and one replica, which gives no broker redundancy.

## What does a consumer group do?

Consumers in one group divide the topic partitions. Kafka keeps a checkpoint for each group and partition. A separate group can replay retained data independently. A rebalance changes partition ownership when members join or leave. The consumer handles one record at a time and never commits an offset in rebalance callbacks.

## How can a duplicate happen?

Suppose PostgreSQL commits a row and the process exits before Kafka records the checkpoint. The same record arrives again after restart. PostgreSQL's primary key rejects a second insertion of that event ID, so the consumer can acknowledge the replay safely. This is at-least-once delivery with idempotent database writes. Two systems have separate commits, so the project does not claim a distributed exactly-once transaction.

## What happens to bad data?

Malformed JSON and schema violations go to quarantine with original bytes, source coordinates, validation reason, and a database timestamp. Coordinates identify the Kafka delivery even when its payload has no valid event ID. A database outage is retried and eventually stops the consumer without advancing the failed record's checkpoint. Invalid data and infrastructure failures require different handling.

## Event time versus ingestion time

Event time says when the simulated measurement occurred. Ingestion time says when PostgreSQL received it. Airflow groups device measurements by event time and quarantine counts by ingestion time because rejected payloads may have invalid timestamps. Each hourly run replaces the last three completed UTC hours in a transaction and reconciles counts before committing. Late events within that lookback appear on subsequent runs. Older arrivals need an explicit historical rerun.

## Why PostgreSQL and SQL?

Typed columns, constraints, primary keys, transactions, indexes, and aggregation queries make correctness visible and testable. Parameterized SQL keeps data separate from SQL syntax. The consumer uses one reusable connection with explicit transactions. Per-record commits simplify recovery and limit throughput through extra round trips.

## What does the dashboard prove?

Its figures come from stored rows. Recent reporting uses ingestion timestamps, sensor trends use event timestamps, and aggregation freshness uses successfully committed audit rows. Fresh data can coexist with failures elsewhere. The dashboard does not implement broker lag or a complete health monitor. Its read-only role can read measurements and validation reasons while access to quarantine payloads is restricted.

## Interpreting performance measurements

The original recorded run published and acknowledged 10,000 events and persisted 10,000 unique rows in 22.395 seconds, or 446.53 events/s. Its unchanged artifact is `results/benchmark.json`; it lacks some provenance fields and exact-ID set comparison. New trials under `results/benchmarks/` record those fields and reconcile exact identities and per-partition checkpoints. See `docs/verification.md` for the measured comparison.

The wall-clock timer includes publication, group startup, persistence, and Kafka checkpoint confirmation. It measures finite batch completion rather than steady-state capacity. A configured producer rate is a pacing target. Event-to-insertion latency ends at the INSERT timestamp before database commit; it includes queueing after event generation and is not acknowledgment latency or isolated consumer CPU time. Local runs have limited generalizability.

## Next steps

Batch transactions and offset commits after measuring their effect on replay and shutdown behavior. Add explicit migrations for later schema changes, service-specific ingestion roles, and monitoring of Kafka lag. The README links to the hosted CI workflow and recorded runs. A production deployment would need replication, access controls, encrypted connections, managed secrets, backups, and load testing appropriate to its requirements.

## Design review checklist

- Show the two commits and explain the failure window between them.
- Explain why a new consumer group can replay data while a restarted group resumes.
- Describe which timestamps drive each dashboard panel.
- Explain why a failed Airflow quality check rolls back the aggregate refresh.
- State the measured benchmark configuration and the resource constraints before discussing throughput.
