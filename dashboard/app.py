"""Operational view for the local synthetic telemetry pipeline."""

from datetime import UTC, datetime

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

from dashboard import queries


def utc(value):
    return value.strftime("%Y-%m-%d %H:%M:%S UTC") if value is not None else "No data"


def trend(rows, metric, unit):
    frame = pd.DataFrame(rows)
    # Use Vega-Lite's UTC scale to keep axis labels independent of browser timezone.
    chart = alt.Chart(frame).mark_line(point=len(frame) < 60).encode(
        x=alt.X("bucket:T", title="Event time (UTC)", scale=alt.Scale(type="utc")),
        y=alt.Y(f"{metric}:Q", title=unit, scale=alt.Scale(zero=False)),
        color=alt.Color("device_id:N", title="Device"),
        tooltip=[alt.Tooltip("bucket:T", title="UTC", format="%Y-%m-%d %H:%M", timeUnit="utcyearmonthdatehoursminutes"),
                 "device_id:N", alt.Tooltip(f"{metric}:Q", title=unit, format=".2f")],
    ).properties(height=200)
    st.altair_chart(chart, width="stretch")


st.set_page_config(page_title="Device telemetry | Operations", layout="wide")
st.title("Device telemetry")
st.caption("Synthetic robotic-device data · Local operations dashboard · UTC")
hours = st.sidebar.selectbox("Time window", [0.25, 1, 6, 24, 72], index=1,
                             format_func=lambda value: "Last 15 minutes" if value == 0.25 else f"Last {value} hour{'s' if value != 1 else ''}")
st.sidebar.button("Refresh data", width="stretch")

try:
    with queries.connect() as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        devices = connection.execute("SELECT DISTINCT device_id FROM telemetry_events ORDER BY device_id").fetchall()
        device = st.sidebar.selectbox("Device", [None, *(row["device_id"] for row in devices)],
                                      format_func=lambda value: "All devices" if value is None else value)
        snapshot = queries.load_dashboard(connection, datetime.now(UTC), hours, device)
except (psycopg.Error, KeyError):
    st.error("The dashboard could not read PostgreSQL. Check the database and analytics setup, then refresh.")
    st.stop()

m1, m2, m3 = st.columns(3)
m1.metric("Reporting in last 5 minutes", f"{snapshot['reporting']:,}")
m2.metric("Accepted events · all time", f"{snapshot['accepted']:,}")
m3.metric("Quarantine · all devices", f"{snapshot['quarantined']:,}")
m3.caption("Selected time window; unaffected by the device filter.")

st.markdown("#### Data freshness")
fresh, ingest, aggregate = st.columns(3)
fresh.caption("Latest device event")
fresh.write(utc(snapshot["latest_event"]))
ingest.caption("Latest accepted database write")
ingest.write(utc(snapshot["latest_ingestion"]))
aggregate.caption("Last successful aggregation")
aggregate.write(utc(snapshot["last_aggregation"]))
st.caption("Freshness reflects stored timestamps. It does not measure Kafka lag or overall pipeline health.")

with st.container(border=True):
    st.subheader("Ingestion rate")
    if any(row["events"] for row in snapshot["rate"]):
        chart = alt.Chart(pd.DataFrame(snapshot["rate"])).mark_area(line=True, opacity=0.35).encode(
            x=alt.X("minute:T", title="Ingestion time (UTC)", scale=alt.Scale(type="utc")),
            y=alt.Y("events:Q", title="Accepted events / minute"),
        ).properties(height=220)
        st.altair_chart(chart, width="stretch")
    else:
        st.info("No accepted records were ingested in this window.")

with st.container(border=True):
    st.subheader("Latest device readings")
    if snapshot["latest"]:
        st.dataframe(snapshot["latest"], column_order=["device_id", "device_status", "event_at", "temperature_c",
                                                      "vibration_mm_s", "motor_current_a", "ingested_at"], hide_index=True)
    else:
        st.info("No device readings match this event-time window.")

trends_tab, hourly_tab, quarantine_tab = st.tabs(["Sensor trends", "Hourly aggregates", "Quarantine"])
with trends_tab:
    st.caption("Five-minute averages by device event time.")
    if snapshot["trends"]:
        for metric, unit in [("temperature_c", "Temperature (°C)"), ("vibration_mm_s", "Vibration (mm/s)"),
                             ("motor_current_a", "Motor current (A)")]:
            trend(snapshot["trends"], metric, unit)
    else:
        st.info("No sensor history in the selected event-time window.")
with hourly_tab:
    st.caption("Full UTC hours calculated by Airflow. Up to 1,000 per-device rows are shown.")
    if snapshot["hourly"]:
        st.dataframe(snapshot["hourly"], hide_index=True, width="stretch")
    else:
        st.info("No hourly device aggregates in this window yet.")
    if snapshot["hourly_rejects"]:
        st.markdown("**Hourly quarantines · all devices**")
        st.dataframe(snapshot["hourly_rejects"], hide_index=True, width="stretch")
with quarantine_tab:
    st.caption("Quarantine is global because rejected records may have no trustworthy device ID. An event may have several reasons.")
    if snapshot["reasons"]:
        st.dataframe(snapshot["reasons"], hide_index=True, width="stretch")
    else:
        st.info("No quarantined records in this window.")
