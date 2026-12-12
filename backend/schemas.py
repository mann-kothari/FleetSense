
from datetime import datetime
from pydantic import BaseModel, Field


class TelemetryEvent(BaseModel):
    event_id: str
    truck_id: str
    shipment_id: str
    timestamp: datetime

    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)

    speed_kmph: float = Field(ge=0)
    temperature_c: float
    humidity: float = Field(ge=0, le=100)

    door_open: bool
    fuel_level: float = Field(ge=0, le=100)
    engine_status: str

    route_id: str
    event_type: str = "TELEMETRY"
