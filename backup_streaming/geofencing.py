
import json
import math
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"

# Demo coordinates. Replace with actual warehouse/customer coordinates.
GEOFENCES = {
    "MUMBAI_WAREHOUSE": {
        "latitude": 19.0760,
        "longitude": 72.8777,
        "radius_km": 1.0
    },
    "PUNE_CUSTOMER": {
        "latitude": 18.5204,
        "longitude": 73.8567,
        "radius_km": 1.0
    }
}

consumer = KafkaConsumer(
    "truck-telemetry",
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="fleetsense-geofencing"
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

# Remember whether each truck is inside each geofence.
truck_locations = {}


def distance_km(lat1, lon1, lat2, lon2):
    radius = 6371

    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)

    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )

    return 2 * radius * math.asin(math.sqrt(a))


print("FleetSense geofencing started...")

try:
    for message in consumer:
        event = message.value

        truck_id = event["truck_id"]
        lat = event["latitude"]
        lon = event["longitude"]

        if truck_id not in truck_locations:
            truck_locations[truck_id] = {}

        for location, fence in GEOFENCES.items():

            distance = distance_km(
                lat, lon,
                fence["latitude"],
                fence["longitude"]
            )

            inside = distance <= fence["radius_km"]
            previous = truck_locations[truck_id].get(location)

            event_type = None

            if previous is None:
                if inside:
                    event_type = "GEOFENCE_ENTER"
            elif inside and not previous:
                event_type = "GEOFENCE_ENTER"
            elif not inside and previous:
                event_type = "GEOFENCE_EXIT"

            truck_locations[truck_id][location] = inside

            if event_type:
                geo_event = {
                    "truck_id": truck_id,
                    "shipment_id": event["shipment_id"],
                    "location": location,
                    "event_type": event_type,
                    "timestamp": event["timestamp"],
                    "distance_km": round(distance, 3)
                }

                producer.send("shipment-events", geo_event)
                producer.flush()

                print("GEOFENCE EVENT:", geo_event)

except KeyboardInterrupt:
    print("Geofencing stopped.")

finally:
    consumer.close()
    producer.close()
