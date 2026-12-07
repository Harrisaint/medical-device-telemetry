# Dashboard demonstration

Screenshots in `images/` are browser captures of the running application with synthetic data. They are not mockups, and the displayed measurements are not clinical signals.

The overview and quarantine captures use the sustained current-time workload below. Accepted totals are cumulative for the selected device(s); quarantine counts use the selected window and remain global. The useful device-trend capture is preserved from the earlier two-publication demo (2,600 accepted records and 40 quarantines).

Airflow's UI capture uses the browser's UTC−05:00 display timezone; the DAG schedule and SQL windows remain UTC. The left-side run history includes deliberately failed acceptance fixtures. The selected scheduled run and its task both succeeded.

## Reproduce the view

Follow the README quick start, then run these PowerShell commands from the repository root:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Run-DashboardDemo.ps1
$boundary = [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:00:00+00:00')
docker compose exec -T airflow airflow dags test telemetry_hourly $boundary
```

`Run-DashboardDemo.ps1` runs the existing producer sequentially at 5, 10, and 15 events/s, each for 240 seconds (1,200 + 2,400 + 3,600 = 7,200 records). Ten devices rotate throughout each phase. Seeds are 42, 47, and 52, with a 1% invalid-record probability. The actual rejected count depends on that selection; 1% is a probability, not a guaranteed count.

No `--start-at` is supplied: event timestamps come from the live producer clock, and PostgreSQL supplies real insertion timestamps. Every record travels through Kafka and the consumer. No rows or insertion timestamps are fabricated. Select **Last 15 minutes** after the roughly 12-minute publication and refresh promptly while devices still count as recently reporting. `-SecondsPerRate` can shorten the demonstration (minimum 60 seconds per rate).

This is a visual workload, not a throughput benchmark. The rates are publication targets, and no capacity or latency claim is derived from these screenshots. Existing benchmark artifacts are unchanged.

### Captured demonstration

The December 7, 2026 capture used the command above against the isolated demonstration stack. Publication ran from 08:29:14 to 08:41:19 UTC with the existing producer and consumer.

| Target rate | Records acknowledged by Kafka | Intentionally invalid records |
|---|---:|---:|
| 5 events/s | 1,200 | 15 |
| 10 events/s | 2,400 | 21 |
| 15 events/s | 3,600 | 21 |
| Total | 7,200 | 57 |

All producer phases reported zero failed or outstanding deliveries. Read-only database counts for this publication interval found 7,143 accepted records across ten devices and 57 quarantines, reconciling to 7,200 published records. This count check is separate from the benchmark's exact event-ID reconciliation.

The overview therefore shows 9,743 cumulative accepted records, including 2,600 earlier demo records, and 57 quarantines within its 15-minute window. Its ingestion graph counts accepted database writes per minute; the first and final publication minutes are partial bins. The selected-device quarantine view retains the same global rejection count. Captures contain synthetic device identifiers and application content only.

The hourly refresh excludes the incomplete current UTC hour. The additional hourly-aggregate capture uses a six-hour window to show actual completed-hour rows from the earlier synthetic history; it does not claim the current incomplete demo hour has already been aggregated. `Seed-Demo.ps1` remains available for that event-time history, but its rapid publication produces sparse insertion spikes.

## Views

| Image | View |
|---|---|
| [Overview](images/dashboard-overview.png) | Metrics, freshness, ingestion history, and current readings |
| [Selected-device trends](images/dashboard-device-trends.png) | A single device's event-time sensor averages |
| [Quarantine](images/dashboard-quarantine.png) | Global counts and rejection reasons under device filtering |
| [Hourly aggregates](images/dashboard-hourly-aggregates.png) | Actual completed-hour rows, viewed over six hours |
| [Airflow](images/airflow-success.png) | Actual successful DAG execution in the Airflow UI |

## Manual capture procedure

1. Open `http://localhost:8501`, select **Last 15 minutes**, and press **Refresh data**. Capture the overview at approximately 1440 px width, including the latest-readings table.
2. Select `robot-001`, keep **Sensor trends** active, and scroll to show all three labeled plots. Capture the device filter and plots when possible.
3. Select **Quarantine** and capture the global count and `motor_current_a` rejection reason. Device filtering must not change the quarantine count.
4. Open `http://localhost:8080`, log in privately, open `telemetry_hourly`, and select an actual successful run. Capture its run/task state, not the login screen or credential-bearing logs. Acceptance checks deliberately create failed quality-check runs too; do not present those as unexpected production incidents.
5. For hourly aggregates, select **Last 6 hours** and **All devices**, open **Hourly aggregates**, and scroll to frame the completed-hour table and hourly quarantine counts. A fresh stack needs completed-hour event history before this view contains rows.

For an isolated verification stack, use its configured UI ports instead. Captures should contain only page content: exclude browser profiles, local personal paths, passwords, tokens, and terminals showing Airflow standalone login output.
