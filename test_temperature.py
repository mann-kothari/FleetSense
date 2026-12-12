
import json
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "truck-telemetry"

TRUCK_ID = "TRUCK_TEMP_TEST"
SHIPMENT_ID = "SHIPMENT_TEMP_TEST"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda data: json.dumps(data).encode("utf-8"),
    acks="all"
)

start_time = datetime.now(timezone.utc)

test_events = [
    {
        "offset_minutes": 0,
        "temperature_c": 10.5,
        "description": "Excursion starts"
    },
    {
        "offset_minutes": 2,
        "temperature_c": 11.0,
        "description": "Excursion continues"
    },
    {
        "offset_minutes": 4,
        "temperature_c": 10.8,
        "description": "Excursion continues"
    },
    {
        "offset_minutes": 6,
        "temperature_c": 10.2,
        "description": "Sustained excursion should trigger"
    },
    {
        "offset_minutes": 7,
        "temperature_c": 5.0,
        "description": "Temperature recovers"
    }
]

print("Starting controlled temperature test...")

for item in test_events:

    event_time = start_time + timedelta(
        minutes=item["offset_minutes"]
    )

    event = {
        "event_id": f"TEMP_TEST_{item['offset_minutes']}",
        "truck_id": TRUCK_ID,
        "shipment_id": SHIPMENT_ID,
        "timestamp": event_time.isoformat(),
        "latitude": 19.0760,
        "longitude": 72.8777,
        "speed_kmph": 0,
        "temperature_c": item["temperature_c"],
        "humidity": 50,
        "door_open": False,
        "fuel_level": 80,
        "engine_status": "RUNNING",
        "route_id": "TEMP_TEST_ROUTE",
        "event_type": "TELEMETRY",
        "is_late": False
    }

    producer.send(TOPIC, event).get(timeout=30)

    print(
        f"Published: {item['description']} | "
        f"{item['temperature_c']} C | "
        f"{event_time.isoformat()}"
    )

    time.sleep(2)

producer.flush()
producer.close()

print("Controlled temperature test completed.")
