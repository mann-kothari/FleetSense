
import json
import time
from datetime import datetime, timezone, timedelta

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "truck-telemetry"

TRUCK_ID = "TRUCK_GEOFENCE_TEST"
SHIPMENT_ID = "SHIPMENT_GEOFENCE_TEST"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda data: json.dumps(data).encode("utf-8"),
    acks="all"
)

# Mumbai warehouse coordinates: 19.0760, 72.8777
test_locations = [
    {
        "latitude": 19.1000,
        "longitude": 72.8777,
        "description": "Outside warehouse"
    },
    {
        "latitude": 19.0760,
        "longitude": 72.8777,
        "description": "Inside warehouse"
    },
    {
        "latitude": 19.1000,
        "longitude": 72.8777,
        "description": "Outside warehouse again"
    }
]

print("Starting controlled geofencing test...")

for index, location in enumerate(test_locations):

    event = {
        "event_id": f"GEOFENCE_TEST_{index + 1}",
        "truck_id": TRUCK_ID,
        "shipment_id": SHIPMENT_ID,
        "timestamp": (
            datetime.now(timezone.utc) +
            timedelta(seconds=index)
        ).isoformat(),
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "speed_kmph": 30,
        "temperature_c": 5.0,
        "humidity": 50,
        "door_open": False,
        "fuel_level": 80,
        "engine_status": "RUNNING",
        "route_id": "GEOFENCE_TEST_ROUTE",
        "event_type": "TELEMETRY",
        "is_late": False
    }

    producer.send(TOPIC, event).get(timeout=30)

    print(
        f"Published {index + 1}: "
        f"{location['description']}"
    )

    time.sleep(2)

producer.flush()
producer.close()

print("Geofencing test completed.")
