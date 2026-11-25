"""Print the Airflow metadata URL for Airflow's command-backed configuration."""

import os
from urllib.parse import quote

password = quote(os.environ["AIRFLOW_METADATA_PASSWORD"], safe="")
print(f"postgresql+psycopg2://telemetry_airflow_meta:{password}@postgres:5432/telemetry_airflow", end="")
