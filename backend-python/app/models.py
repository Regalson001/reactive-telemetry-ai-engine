from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field


class Severity(str, Enum):
    info = "info"
    warning = "warning"
    critical = "critical"


class TelemetryEvent(BaseModel):
    model_config = ConfigDict(extra="allow")

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    device_id: str = Field(min_length=1, max_length=100)
    metric: str = Field(min_length=1, max_length=100)
    value: float
    unit: str = Field(default="", max_length=30)
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    tags: dict[str, Any] = Field(default_factory=dict)


class TelemetryBatch(BaseModel):
    events: list[TelemetryEvent] = Field(min_length=1, max_length=1000)


class Incident(BaseModel):
    incident_id: str = Field(default_factory=lambda: str(uuid4()))
    event_id: str
    device_id: str
    metric: str
    value: float
    severity: Severity
    message: str
    detected_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    triage: dict[str, Any] | None = None


class SimulationRequest(BaseModel):
    metric: str = "cpu_usage"
    device_id: str = "simulated-device"
    count: int = Field(default=20, ge=1, le=500)
    amplitude: float = Field(default=2.0, gt=0, le=1000)


class TriageResponse(BaseModel):
    incident_id: str
    summary: str
    probable_causes: list[str]
    recommended_actions: list[str]
    confidence: float
    generated_by: str
