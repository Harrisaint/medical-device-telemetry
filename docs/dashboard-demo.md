# Dashboard demonstration

Screenshots in `images/` are browser captures of the running application with synthetic data. They are not mockups, and the displayed measurements are not clinical signals.

The publication captures followed two demo publications, so the overview contains 2,600 accepted records and 40 quarantines. One fresh invocation creates 1,300 accepted records and 20 quarantines. The selected-device total is smaller; quarantine stays global.

Airflow's UI capture uses the browser's UTC−05:00 display timezone; the DAG schedule and SQL windows remain UTC. The left-side run history includes deliberately failed acceptance fixtures. The selected scheduled run and its task both succeeded.

## Reproduce the view

Follow the README quick start, then run these PowerShell commands from the repository root:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/Seed-Demo.ps1
$boundary = [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:00:00+00:00')
docker compose exec -T airflow airflow dags test telemetry_hourly $boundary
```

`Seed-Demo.ps1` calls the existing producer for 13 short batches spaced across the preceding hour, followed by 20 intentionally invalid records. Event times are recent; insertion times reflect when the demo is run. Wait for the consumer to persist the batch before refreshing. The hourly refresh excludes the incomplete current UTC hour.

## Views

| Image | View |
|---|---|
| [Overview](images/dashboard-overview.png) | Metrics, freshness, ingestion history, and current readings |
| [Selected-device trends](images/dashboard-device-trends.png) | A single device's event-time sensor averages |
| [Quarantine](images/dashboard-quarantine.png) | Global counts and rejection reasons under device filtering |
| [Airflow](images/airflow-success.png) | Actual successful DAG execution in the Airflow UI |

## Manual capture procedure

1. Open `http://localhost:8501`, select **Last 1 hour** or **Last 6 hours**, and press **Refresh data**. Capture the overview at approximately 1440 px width.
2. Select `robot-001`, keep **Sensor trends** active, and scroll to show all three labeled plots. Capture the device filter and plots when possible.
3. Select **Quarantine** and capture the global count and `motor_current_a` rejection reason. Device filtering must not change the quarantine count.
4. Open `http://localhost:8080`, log in privately, open `telemetry_hourly`, and select an actual successful run. Capture its run/task state, not the login screen or credential-bearing logs. Acceptance checks deliberately create failed quality-check runs too; do not present those as unexpected production incidents.

For an isolated verification stack, use its configured UI ports instead. Captures should contain only page content: exclude browser profiles, local personal paths, passwords, tokens, and terminals showing Airflow standalone login output.
