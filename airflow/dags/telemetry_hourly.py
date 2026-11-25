"""Refresh recent UTC hours and validate source-to-aggregate reconciliation."""

import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
import psycopg2
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

LOOKBACK_HOURS = 3
SQL_PATH = Path("/opt/project/analytics/refresh_hourly.sql")
CHECK_COUNTS = """
SELECT
    (SELECT count(*) FROM telemetry_events WHERE event_at >= %(start)s AND event_at < %(end)s),
    (SELECT coalesce(sum(event_count), 0) FROM hourly_device_metrics WHERE hour_start >= %(start)s AND hour_start < %(end)s),
    (SELECT count(*) FROM quarantined_events WHERE quarantined_at >= %(start)s AND quarantined_at < %(end)s),
    (SELECT coalesce(sum(rejected_count), 0) FROM hourly_quarantine_counts WHERE hour_start >= %(start)s AND hour_start < %(end)s),
    (SELECT count(*) FROM hourly_device_metrics WHERE hour_start >= %(start)s AND hour_start < %(end)s
        AND (avg_temperature_c > max_temperature_c + 1e-9 OR avg_vibration_mm_s > max_vibration_mm_s + 1e-9
             OR avg_motor_current_a > max_motor_current_a + 1e-9))
"""


@dag(
    schedule=CronDataIntervalTimetable("0 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["synthetic-telemetry"],
)
def telemetry_hourly():
    @task(execution_timeout=timedelta(minutes=2))
    def refresh_and_check():
        end = get_current_context()["data_interval_end"].in_timezone("UTC")
        window = {"start": end - timedelta(hours=LOOKBACK_HOURS), "end": end}
        connection = psycopg2.connect(
            host="postgres", dbname=os.environ["TELEMETRY_DB"], user="telemetry_airflow",
            password=os.environ["AIRFLOW_ANALYTICS_PASSWORD"], connect_timeout=5,
            options="-c timezone=UTC -c statement_timeout=30000",
        )
        try:
            connection.set_session(isolation_level="REPEATABLE READ")
            with connection, connection.cursor() as cursor:
                cursor.execute(SQL_PATH.read_text(encoding="utf-8"), window)
                cursor.execute(CHECK_COUNTS, window)
                raw, rolled, rejects, rolled_rejects, impossible_metrics = cursor.fetchone()
                if raw != rolled or rejects != rolled_rejects or impossible_metrics:
                    raise ValueError(f"Quality check failed for {window}: {raw=}, {rolled=}, {rejects=}, "
                                     f"{rolled_rejects=}, {impossible_metrics=}")
                cursor.execute("""
                    INSERT INTO aggregation_runs (window_end, window_start) VALUES (%(end)s, %(start)s)
                    ON CONFLICT (window_end) DO UPDATE SET window_start = EXCLUDED.window_start,
                    completed_at = clock_timestamp()
                """, window)
            logging.info("Reconciled UTC interval %s to %s: %s accepted, %s rejected", window["start"], end, raw, rejects)
        finally:
            connection.close()

    refresh_and_check()


telemetry_hourly()
