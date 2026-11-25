BEGIN;

CREATE TABLE telemetry_events (
    event_id uuid PRIMARY KEY,
    device_id text NOT NULL CHECK (btrim(device_id) <> ''),
    event_at timestamptz NOT NULL,
    temperature_c double precision NOT NULL
        CHECK (temperature_c > '-Infinity' AND temperature_c < 'Infinity'),
    motor_current_a double precision NOT NULL
        CHECK (motor_current_a >= 0 AND motor_current_a < 'Infinity'),
    vibration_mm_s double precision NOT NULL
        CHECK (vibration_mm_s >= 0 AND vibration_mm_s < 'Infinity'),
    procedure_id text NOT NULL CHECK (btrim(procedure_id) <> ''),
    device_status text NOT NULL CHECK (device_status IN ('idle', 'active', 'warning', 'fault')),
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX telemetry_events_device_time_idx ON telemetry_events (device_id, event_at);
CREATE INDEX telemetry_events_ingested_at_idx ON telemetry_events (ingested_at);

CREATE TABLE quarantined_events (
    source_topic text NOT NULL,
    source_partition integer NOT NULL CHECK (source_partition >= 0),
    source_offset bigint NOT NULL CHECK (source_offset >= 0),
    raw_payload bytea,
    reason text NOT NULL CHECK (btrim(reason) <> ''),
    quarantined_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_topic, source_partition, source_offset)
);

CREATE INDEX quarantined_events_quarantined_at_idx ON quarantined_events (quarantined_at);

COMMIT;
