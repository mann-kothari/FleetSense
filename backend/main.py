from fastapi import FastAPI, HTTPException
import json
import logging
import redis

from kafka import KafkaProducer
from kafka.errors import KafkaError

from backend.schemas import TelemetryEvent
from backend.alert_listener import start_alert_listener
from backend.alert_store import get_alerts

from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("fleetsense-api")

app = FastAPI(title="FleetSense API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173"
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

redis_client = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

kafka_producer = None


@app.on_event("startup")
def startup_event():
    global kafka_producer

    try:
        kafka_producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda value: json.dumps(
                value, default=str
            ).encode("utf-8"),
            acks="all",
            retries=10
        )

        logger.info("Kafka producer connected.")

    except Exception:
        logger.exception("Kafka producer connection failed.")

    start_alert_listener()


@app.on_event("shutdown")
def shutdown_event():
    global kafka_producer

    if kafka_producer is not None:
        kafka_producer.flush(timeout=10)
        kafka_producer.close(timeout=10)
        logger.info("Kafka producer closed.")


@app.get("/")
def home():
    return {"message": "FleetSense API is running"}


@app.get("/health")
def health():
    kafka_status = "connected"
    redis_status = "connected"

    try:
        redis_client.ping()
    except redis.RedisError:
        redis_status = "disconnected"

    if kafka_producer is None:
        kafka_status = "disconnected"

    return {
        "status": "healthy" if (
            redis_status == "connected"
            and kafka_status == "connected"
        ) else "degraded",
        "kafka": kafka_status,
        "redis": redis_status
    }


@app.post("/api/v1/telemetry")
def receive_telemetry(data: TelemetryEvent):
    if kafka_producer is None:
        raise HTTPException(
            status_code=503,
            detail="Kafka producer is unavailable"
        )

    try:
        event = data.model_dump(mode="json")

        future = kafka_producer.send(
            "truck-telemetry",
            value=event
        )

        metadata = future.get(timeout=10)

        return {
            "message": "Telemetry published successfully",
            "event_id": data.event_id,
            "truck_id": data.truck_id,
            "shipment_id": data.shipment_id,
            "temperature": data.temperature_c,
            "kafka": {
                "topic": metadata.topic,
                "partition": metadata.partition,
                "offset": metadata.offset
            }
        }

    except KafkaError:
        logger.exception("Kafka telemetry publishing failed.")
        raise HTTPException(
            status_code=503,
            detail="Failed to publish telemetry to Kafka"
        )

    except Exception:
        logger.exception("Telemetry processing failed.")
        raise HTTPException(
            status_code=500,
            detail="Telemetry processing failed"
        )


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


@app.get("/api/v1/shipments")
def get_shipments():
    """Return the latest known state for every shipment with geofence events."""
    shipment_ids = redis_client.smembers("fleetsense:shipments")
    shipments = []

    for shipment_id in sorted(shipment_ids):
        latest = redis_client.get(
            f"fleetsense:shipment:{shipment_id}:latest"
        )
        if latest:
            shipments.append(json.loads(latest))

    return {
        "count": len(shipments),
        "shipments": shipments
    }


@app.get("/api/v1/shipments/{shipment_id}")
def get_shipment(shipment_id: str):
    """Return the latest state and recent geofence-event history."""
    latest = redis_client.get(
        f"fleetsense:shipment:{shipment_id}:latest"
    )

    if not latest:
        raise HTTPException(
            status_code=404,
            detail=f"No shipment events found for {shipment_id}"
        )

    event_records = redis_client.lrange(
        f"fleetsense:shipment:{shipment_id}:events",
        0,
        99
    )

    return {
        "shipment": json.loads(latest),
        "events": [json.loads(record) for record in event_records]
    }
