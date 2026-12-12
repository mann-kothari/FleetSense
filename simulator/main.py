
import json
import time
import random
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

truck_id = "TRUCK_001"
shipment_id = "SHIP_001"

latitude = 19.0760
longitude = 72.8777

print("FleetSense truck simulator started...")

try:
    while True:
        latitude += random.uniform(0.001, 0.003)
        longitude += random.uniform(0.001, 0.003)

        event = {
            "event_id": str(uuid.uuid4()),
            "truck_id": truck_id,
            "shipment_id": shipment_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "latitude": round(latitude, 6),
            "longitude": round(longitude, 6),
            "speed_kmph": round(random.uniform(35, 70), 2),
            "temperature_c": round(random.uniform(9, 10), 2),
            "humidity": random.randint(50, 80),
            "door_open": random.random() < 0.05,
            "fuel_level": round(random.uniform(40, 100), 2),
            "engine_status": "ON",
            "route_id": "MUM_PUN_01",
            "event_type": "TELEMETRY"
        }

        producer.send("truck-telemetry", event)
        producer.flush()

        print("Sent:", event)
        time.sleep(1)

except KeyboardInterrupt:
    print("Simulator stopped.")

finally:
    producer.close()
