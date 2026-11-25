"""Version 1 event contract for the telemetry.v1 Kafka topic."""

from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator

Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, pattern=r"^[^\x00]+$")]
DeviceStatus = Literal["idle", "active", "warning", "fault"]


class TelemetryEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False, frozen=True)

    event_id: UUID
    device_id: Identifier
    procedure_id: Identifier
    event_at: AwareDatetime
    device_status: DeviceStatus
    temperature_c: float
    vibration_mm_s: Annotated[float, Field(ge=0)]
    motor_current_a: Annotated[float, Field(ge=0)]

    @field_validator("event_at")
    @classmethod
    def normalize_event_time(cls, value: datetime) -> datetime:
        try:
            return value.astimezone(UTC)
        except OverflowError as error:
            raise ValueError("event time is outside the supported UTC range") from error
