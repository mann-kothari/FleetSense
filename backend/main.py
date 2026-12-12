
from fastapi import FastAPI
import json
import redis

from fastapi import HTTPException
from backend.schemas import TelemetryEvent
from backend.alert_listener import start_alert_listener
from backend.alert_store import get_alerts

app = FastAPI(title="FleetSense API")

redis_client = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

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

@app.get("/api/v1/trucks")
def get_live_trucks():
    truck_ids = redis_client.smembers("fleetsense:trucks")

    trucks = []

    for truck_id in sorted(truck_ids):
        state = redis_client.get(f"fleetsense:truck:{truck_id}")

        if state:
            trucks.append(json.loads(state))

    return {
        "count": len(trucks),
        "trucks": trucks
    }


@app.get("/api/v1/trucks/{truck_id}")
def get_live_truck(truck_id: str):
    state = redis_client.get(f"fleetsense:truck:{truck_id}")

    if not state:
        raise HTTPException(
            status_code=404,
            detail=f"No live state found for {truck_id}"
        )

    return json.loads(state)
