
from fastapi import FastAPI

from backend.schemas import TelemetryEvent
from backend.alert_listener import start_alert_listener
from backend.alert_store import get_alerts

app = FastAPI(title="FleetSense API")


@app.get("/")
def home():
    return {"message": "FleetSense API is running"}


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.post("/api/v1/telemetry")
def receive_telemetry(data: TelemetryEvent):
    return {
        "message": "Telemetry received successfully",
        "truck_id": data.truck_id,
        "shipment_id": data.shipment_id,
        "temperature": data.temperature_c,
        "location": {
            "latitude": data.latitude,
            "longitude": data.longitude
        }
    }


@app.on_event("startup")
def startup_event():
    start_alert_listener()


@app.get("/alerts")
def read_alerts():
    current_alerts = get_alerts()

    return {
        "count": len(current_alerts),
        "alerts": current_alerts
    }
