CREATE TABLE IF NOT EXISTS hourly_device_metrics (
    hour_start timestamptz NOT NULL,
    device_id text NOT NULL,
    event_count bigint NOT NULL CHECK (event_count > 0),
    avg_temperature_c double precision NOT NULL,
    max_temperature_c double precision NOT NULL,
    avg_vibration_mm_s double precision NOT NULL,
    max_vibration_mm_s double precision NOT NULL,
    avg_motor_current_a double precision NOT NULL,
    max_motor_current_a double precision NOT NULL,
    PRIMARY KEY (hour_start, device_id)
);

CREATE TABLE IF NOT EXISTS hourly_quarantine_counts (
    hour_start timestamptz PRIMARY KEY,
    rejected_count bigint NOT NULL CHECK (rejected_count > 0)
);

CREATE TABLE IF NOT EXISTS aggregation_runs (
    window_end timestamptz PRIMARY KEY,
    window_start timestamptz NOT NULL CHECK (window_start < window_end),
    completed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS telemetry_events_event_at_idx ON telemetry_events (event_at);
