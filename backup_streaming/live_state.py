
import json
from datetime import datetime, timezone

import redis
from kafka import KafkaConsumer

KAFKA_SERVER = "localhost:9092"
REDIS_HOST = "localhost"
REDIS_PORT = 6379

r = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    decode_responses=True
)

# Verify Redis connection before starting.
r.ping()

consumer = KafkaConsumer(
    "truck-telemetry",
    bootstrap_servers=KAFKA_SERVER,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="fleetsense-live-state"
)

print("FleetSense Redis live-state processor started...")


def update_truck_state(event):
    truck_id = event["truck_id"]

    state = {
        **event,
        "last_updated": datetime.now(timezone.utc).isoformat()
    }

    key = f"fleetsense:truck:{truck_id}"

    # Save the latest state for this truck.
    r.set(key, json.dumps(state))

    # Maintain a set of known truck IDs.
    r.sadd("fleetsense:trucks", truck_id)

    print(
        f"Redis updated: {truck_id} | "
        f"Temperature: {event['temperature_c']} C"
    )


try:
    for message in consumer:
        update_truck_state(message.value)

except KeyboardInterrupt:
    print("Live-state processor stopped.")

finally:
    consumer.close()
    r.close()
