"""Round-robin synthetic telemetry generation, independent of Kafka."""

import json
from datetime import datetime
from random import Random
from uuid import UUID, uuid4, uuid5

from telemetry.schema import TelemetryEvent


class Simulator:
    def __init__(self, device_count: int = 10, seed: int | None = None, run_id: UUID | None = None):
        if device_count < 1:
            raise ValueError("device count must be at least 1")
        self.device_count = device_count
        self.run_id = run_id if run_id is not None else uuid4()
        self._random = Random(seed)
        self._index = 0

    def next_event(self, event_at: datetime) -> TelemetryEvent:
        device_index = self._index % self.device_count + 1
        cycle = self._index // (self.device_count * 30) + 1
        status = self._random.choices(["idle", "active", "warning", "fault"], [18, 72, 8, 2])[0]
        load = {"idle": 0.1, "active": 0.6, "warning": 0.85, "fault": 1.0}[status]
        event = TelemetryEvent(
            event_id=uuid5(self.run_id, str(self._index)),
            device_id=f"robot-{device_index:03d}",
            procedure_id=f"sim-{self.run_id.hex}-{device_index:03d}-{cycle:04d}",
            event_at=event_at,
            device_status=status,
            temperature_c=round(26 + 18 * load + self._random.uniform(-2, 2), 2),
            vibration_mm_s=round(0.1 + 2.5 * load + self._random.uniform(0, 0.2), 3),
            motor_current_a=round(0.05 + 3 * load + self._random.uniform(0, 0.3), 3),
        )
        self._index += 1
        return event


def encode_event(event: TelemetryEvent, invalid: bool = False) -> bytes:
    if not invalid:
        return event.model_dump_json().encode("utf-8")
    payload = event.model_dump(mode="json")
    payload["motor_current_a"] = -1.0
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")
