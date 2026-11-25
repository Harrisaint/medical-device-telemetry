"""Read-only operational queries with explicit event and ingestion clocks."""

import json
import os
from collections import Counter
from datetime import timedelta

import psycopg
from psycopg.rows import dict_row

DEVICE_FILTER = "(%(device)s::text IS NULL OR device_id = %(device)s)"
LATEST_SQL = f"""
SELECT DISTINCT ON (device_id) device_id, device_status, event_at, ingested_at,
       temperature_c, vibration_mm_s, motor_current_a
FROM telemetry_events WHERE {DEVICE_FILTER} AND event_at >= %(start)s AND event_at <= %(now)s
ORDER BY device_id, event_at DESC, ingested_at DESC, event_id DESC
"""


def connect():
    return psycopg.connect(
        host="postgres", port=os.getenv("POSTGRES_PORT", "5432"), dbname=os.environ["TELEMETRY_DB"],
        user="telemetry_dashboard", password=os.environ["DASHBOARD_PASSWORD"], connect_timeout=3,
        application_name="telemetry-dashboard", row_factory=dict_row,
        options="-c timezone=UTC -c statement_timeout=5000 -c default_transaction_read_only=on",
    )


def reason_counts(rows):
    counts = Counter()
    for row in rows:
        try:
            errors = json.loads(row["reason"])
        except (ValueError, TypeError):
            counts[row["reason"]] += row["events"]
            continue
        # A single rejected record can have more than one validation reason.
        labels = {f"{'.'.join(map(str, error['loc'])) or 'payload'} · {error['type']}" for error in errors} if isinstance(errors, list) else {row["reason"]}
        for label in labels:
            counts[label] += row["events"]
    return [{"validation_reason": reason, "events": count} for reason, count in counts.most_common(12)]


def load_dashboard(connection, now, hours, device):
    params = {"now": now, "start": now - timedelta(hours=hours), "recent": now - timedelta(minutes=5), "device": device}
    execute = connection.execute
    summary = execute(f"""
        SELECT count(*) AS accepted,
               count(DISTINCT device_id) FILTER (WHERE ingested_at >= %(recent)s AND ingested_at <= %(now)s) AS reporting,
               max(event_at) AS latest_event, max(ingested_at) AS latest_ingestion
        FROM telemetry_events WHERE {DEVICE_FILTER}
    """, params).fetchone()
    reasons = execute("""
        SELECT reason, count(*) AS events FROM quarantined_events
        WHERE quarantined_at >= %(start)s AND quarantined_at <= %(now)s GROUP BY reason
    """, params).fetchall()
    rate = execute(f"""
        WITH counts AS (
            SELECT date_trunc('minute', ingested_at, 'UTC') AS minute, count(*) AS events
            FROM telemetry_events WHERE {DEVICE_FILTER} AND ingested_at >= %(start)s AND ingested_at <= %(now)s GROUP BY 1
        )
        SELECT buckets.minute, coalesce(counts.events, 0) AS events
        FROM generate_series(date_trunc('minute', %(start)s, 'UTC'), date_trunc('minute', %(now)s, 'UTC'),
                             interval '1 minute') AS buckets(minute)
        LEFT JOIN counts USING (minute) ORDER BY minute
    """, params).fetchall()
    trends = execute(f"""
        SELECT date_bin(interval '5 minutes', event_at, timestamptz '2000-01-01 00:00Z') AS bucket, device_id,
               avg(temperature_c) AS temperature_c, avg(vibration_mm_s) AS vibration_mm_s,
               avg(motor_current_a) AS motor_current_a
        FROM telemetry_events WHERE {DEVICE_FILTER} AND event_at >= %(start)s AND event_at <= %(now)s
        GROUP BY 1, 2 ORDER BY 1, 2
    """, params).fetchall()
    hourly = execute(f"""
        SELECT * FROM hourly_device_metrics WHERE {DEVICE_FILTER} AND hour_start >= date_trunc('hour', %(start)s, 'UTC')
        AND hour_start <= %(now)s ORDER BY hour_start DESC, device_id LIMIT 1000
    """, params).fetchall()
    hourly_rejects = execute("""
        SELECT hour_start, rejected_count FROM hourly_quarantine_counts
        WHERE hour_start >= date_trunc('hour', %(start)s, 'UTC') AND hour_start <= %(now)s ORDER BY hour_start DESC
    """, params).fetchall()
    return {**summary, "quarantined": sum(row["events"] for row in reasons), "reasons": reason_counts(reasons),
            "rate": rate, "latest": execute(LATEST_SQL, params).fetchall(), "trends": trends,
            "hourly": hourly, "hourly_rejects": hourly_rejects,
            "last_aggregation": execute("SELECT max(completed_at) AS value FROM aggregation_runs").fetchone()["value"]}
