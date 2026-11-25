"""Transactional and idempotent writes to the telemetry database."""

import os
from dataclasses import dataclass

import psycopg

from telemetry.schema import TelemetryEvent

INSERT_TELEMETRY = """
    INSERT INTO telemetry_events (
        event_id, device_id, procedure_id, event_at, device_status,
        temperature_c, vibration_mm_s, motor_current_a
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (event_id) DO NOTHING
"""
INSERT_QUARANTINE = """
    INSERT INTO quarantined_events (source_topic, source_partition, source_offset, raw_payload, reason)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (source_topic, source_partition, source_offset) DO NOTHING
"""


@dataclass(frozen=True)
class SourcePosition:
    topic: str
    partition: int
    offset: int


@dataclass(frozen=True)
class QuarantinedEvent:
    source: SourcePosition
    payload: bytes | None
    reason: str


def connect_database() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "telemetry"),
        user=os.getenv("POSTGRES_USER", "telemetry"),
        password=os.environ["POSTGRES_PASSWORD"],
        application_name="telemetry-consumer",
        connect_timeout=3,
        keepalives_idle=5,
        keepalives_interval=2,
        keepalives_count=2,
        tcp_user_timeout=5000,
        options="-c timezone=UTC -c statement_timeout=5000 -c lock_timeout=4000",
        autocommit=True,
    )


class PostgresWriter:
    def __init__(self) -> None:
        self._connection: psycopg.Connection | None = None

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def persist(self, event: TelemetryEvent | QuarantinedEvent) -> bool:
        """Return whether a new row was inserted, after the transaction commits."""
        if isinstance(event, TelemetryEvent):
            statement = INSERT_TELEMETRY
            parameters = (event.event_id, event.device_id, event.procedure_id, event.event_at,
                          event.device_status, event.temperature_c, event.vibration_mm_s, event.motor_current_a)
        else:
            statement = INSERT_QUARANTINE
            parameters = (event.source.topic, event.source.partition, event.source.offset, event.payload, event.reason)

        if self._connection is None or self._connection.closed:
            self._connection = connect_database()
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(statement, parameters)
            inserted = cursor.rowcount == 1
        return inserted
