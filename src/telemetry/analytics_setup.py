"""Prepare local analytics tables and narrowly scoped service roles."""

import os
from pathlib import Path

from psycopg import sql

from telemetry.storage import connect_database


def ensure_role(connection, name, password):
    role = sql.Identifier(name)
    exists = connection.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)).fetchone()
    command = sql.SQL("ALTER ROLE {} LOGIN PASSWORD {}") if exists else sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}")
    connection.execute(command.format(role, sql.Literal(password)))


def main():
    metadata_password = os.getenv("AIRFLOW_METADATA_PASSWORD")
    analytics_password = os.getenv("AIRFLOW_ANALYTICS_PASSWORD")
    dashboard_password = os.getenv("DASHBOARD_PASSWORD")
    if not (metadata_password and analytics_password) and not dashboard_password:
        raise SystemExit("Run scripts/Initialize-LocalEnvironment.ps1 to configure analytics credentials.")

    with connect_database() as connection:
        with connection.transaction():
            connection.execute(Path("/opt/project/002_analytics.sql").read_text(encoding="utf-8"))
            if metadata_password and analytics_password:
                ensure_role(connection, "telemetry_airflow_meta", metadata_password)
                ensure_role(connection, "telemetry_airflow", analytics_password)
                connection.execute("GRANT SELECT ON telemetry_events, quarantined_events TO telemetry_airflow")
                connection.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON hourly_device_metrics, "
                                   "hourly_quarantine_counts, aggregation_runs TO telemetry_airflow")
            if dashboard_password:
                ensure_role(connection, "telemetry_dashboard", dashboard_password)
                connection.execute("GRANT SELECT ON telemetry_events, hourly_device_metrics, "
                                   "hourly_quarantine_counts, aggregation_runs TO telemetry_dashboard")
                connection.execute("GRANT SELECT (quarantined_at, reason) ON quarantined_events TO telemetry_dashboard")

        if metadata_password and analytics_password:
            if not connection.execute("SELECT 1 FROM pg_database WHERE datname = 'telemetry_airflow'").fetchone():
                connection.execute("CREATE DATABASE telemetry_airflow OWNER telemetry_airflow_meta")
            connection.execute("REVOKE CONNECT ON DATABASE telemetry_airflow FROM PUBLIC")
    print("Analytics schema and configured service roles are ready.")


if __name__ == "__main__":
    main()
