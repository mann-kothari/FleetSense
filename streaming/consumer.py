
import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "truck-telemetry",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="fleetsense-consumer"
)

print("FleetSense consumer listening...")

for message in consumer:
    event = message.value

    print(
        f"Truck: {event['truck_id']} | "
        f"Temperature: {event['temperature_c']}°C | "
        f"Speed: {event['speed_kmph']} km/h | "
        f"GPS: {event['latitude']}, {event['longitude']}"
    )
