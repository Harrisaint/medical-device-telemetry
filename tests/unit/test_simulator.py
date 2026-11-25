import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from pydantic import ValidationError

from telemetry.schema import TelemetryEvent
from telemetry.simulator import Simulator, encode_event

START = datetime(2026, 1, 1, tzinfo=UTC)
RUN_ID = UUID("0e3b8832-3435-4a79-b0e9-a61eb811aada")


@pytest.mark.parametrize("device_count", [1, 3, 10, 13])
def test_round_robin_and_unique_event_ids(device_count):
    simulator = Simulator(device_count, seed=42)
    events = [simulator.next_event(START) for _ in range(device_count * 2)]
    devices = [f"robot-{index:03d}" for index in range(1, device_count + 1)]
    assert [event.device_id for event in events] == devices * 2
    assert len({event.event_id for event in events}) == len(events)
    assert len({event.procedure_id for event in events}) == device_count


def test_reproducible_wire_events_and_distinct_independent_runs():
    left = Simulator(seed=42, run_id=RUN_ID)
    right = Simulator(seed=42, run_id=RUN_ID)
    independent = Simulator(seed=42)
    for index in range(20):
        event_at = START + timedelta(seconds=index / 4)
        first = left.next_event(event_at)
        assert encode_event(first) == encode_event(right.next_event(event_at))
        other = independent.next_event(event_at)
        assert first.event_id != other.event_id
        assert first.temperature_c == other.temperature_c


def test_schema_round_trip_and_time_normalization():
    event = Simulator(seed=42, run_id=RUN_ID).next_event(START)
    body = event.model_dump(mode="json")
    assert body["event_at"] == "2026-01-01T00:00:00Z"
    body["event_at"] = "2025-12-31T19:00:00-05:00"
    parsed = TelemetryEvent.model_validate_json(json.dumps(body))
    assert parsed == event
    assert parsed.event_at.tzinfo is UTC


@pytest.mark.parametrize(("field", "invalid"), [
    ("event_id", "bad-uuid"),
    ("event_at", "2026-01-01T00:00:00"),
    ("event_at", "0001-01-01T00:00:00+01:00"),
    ("device_id", "  "),
    ("device_id", "robot\x00identifier"),
    ("procedure_id", ""),
    ("device_status", "unknown"),
    ("temperature_c", "36.5"),
    ("temperature_c", float("inf")),
    ("vibration_mm_s", -0.1),
    ("motor_current_a", -1),
    ("unexpected", 1),
])
def test_schema_rejects_invalid_fields(field, invalid):
    body = Simulator().next_event(START).model_dump(mode="json")
    body[field] = invalid
    with pytest.raises(ValidationError):
        TelemetryEvent.model_validate_json(json.dumps(body))


def test_invalid_injection_preserves_identity():
    event = Simulator(seed=42, run_id=RUN_ID).next_event(START)
    invalid = encode_event(event, invalid=True)
    body = json.loads(invalid)
    assert body["device_id"] == event.device_id
    assert body["event_id"] == str(event.event_id)
    with pytest.raises(ValidationError, match="motor_current_a"):
        TelemetryEvent.model_validate_json(invalid)
