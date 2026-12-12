
import json
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TELEMETRY_TOPIC = "truck-telemetry"
ALERT_TOPIC = "temperature-alerts"

# Five minutes of continuous excursion
SUSTAINED_SECONDS = 300

consumer = KafkaConsumer(
    TELEMETRY_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="fleetsense-temperature-monitor"
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

# Store the current excursion state for each truck
truck_states = {}

def parse_timestamp(value):
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return timestamp


def publish_alert(event):
    producer.send(ALERT_TOPIC, event)
    producer.flush()
    print("ALERT:", event)


print("FleetSense temperature monitor started...")

try:
    for message in consumer:
        event = message.value

        truck_id = event["truck_id"]
        temperature = float(event["temperature_c"])
        event_time = parse_timestamp(event["timestamp"])

        outside_range = temperature < 2 or temperature > 8

        if outside_range:
            if truck_id not in truck_states:
                truck_states[truck_id] = {
                    "started_at": event_time,
                    "sustained_alert_sent": False
                }

                publish_alert({
                    "truck_id": truck_id,
                    "event_type": "TEMPERATURE_EXCURSION_STARTED",
                    "temperature_c": temperature,
                    "timestamp": event["timestamp"],
                    "message": "Temperature outside safe range of 2-8 C"
                })

            state = truck_states[truck_id]
            duration = (
                event_time - state["started_at"]
            ).total_seconds()

            if (
                duration >= SUSTAINED_SECONDS
                and not state["sustained_alert_sent"]
            ):
                publish_alert({
                    "truck_id": truck_id,
                    "event_type": "SUSTAINED_TEMPERATURE_EXCURSION",
                    "temperature_c": temperature,
                    "duration_seconds": duration,
                    "timestamp": event["timestamp"],
                    "message": "Excursion continued for 5 minutes"
                })

                state["sustained_alert_sent"] = True

        elif truck_id in truck_states:
            state = truck_states.pop(truck_id)

            duration = (
                event_time - state["started_at"]
            ).total_seconds()

            publish_alert({
                "truck_id": truck_id,
                "event_type": "TEMPERATURE_RECOVERED",
                "temperature_c": temperature,
                "duration_seconds": duration,
                "timestamp": event["timestamp"],
                "message": "Temperature returned to safe range"
            })

except KeyboardInterrupt:
    print("Temperature monitor stopped.")

finally:
    consumer.close()
    producer.close()
