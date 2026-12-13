
import json
import logging
import signal
import sys
import math

import redis
from kafka import KafkaConsumer, KafkaProducer

# ---------------- CONFIGURATION ----------------

BOOTSTRAP_SERVERS = "localhost:9092"
TELEMETRY_TOPIC = "truck-telemetry"
SHIPMENT_TOPIC = "shipment-events"

REDIS_HOST = "localhost"
REDIS_PORT = 6379
METRICS_STREAM_KEY = "fleetsense:metrics:stream_processed_total"

CONSUMER_GROUP = "fleetsense-geofencing"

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

# ---------------- LOGGING ----------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("FleetSense.Geofencing")

# ---------------- CONNECTIONS ----------------

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    decode_responses=True
)

redis_client.ping()

consumer = KafkaConsumer(
    TELEMETRY_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    group_id=CONSUMER_GROUP,
    max_poll_records=500
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda data: json.dumps(data).encode("utf-8"),
    acks="all",
    retries=10,
    enable_idempotence=True
)

running = True


def stop_processor(signum, frame):
    global running
    logger.info("Shutdown requested.")
    running = False


signal.signal(signal.SIGINT, stop_processor)
signal.signal(signal.SIGTERM, stop_processor)


# ---------------- GEO HELPERS ----------------

def distance_km(lat1, lon1, lat2, lon2):
    radius = 6371.0

    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)

    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )

    return 2 * radius * math.asin(math.sqrt(a))


def state_key(truck_id):
    return f"fleetsense:geofence:{truck_id}"


def parse_timestamp(value):
    from datetime import datetime, timezone

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.timestamp()


# ---------------- PROCESSING ----------------

def process_event(event):

    truck_id = event["truck_id"]
    shipment_id = event.get("shipment_id", "")
    timestamp = event["timestamp"]

    event_epoch = parse_timestamp(timestamp)

    key = state_key(truck_id)

    previous_timestamp = redis_client.hget(
        key,
        "last_event_timestamp"
    )

    # Reject duplicate or older GPS events.
    if (
        previous_timestamp is not None
        and event_epoch <= float(previous_timestamp)
    ):
        return

    lat = float(event["latitude"])
    lon = float(event["longitude"])

    # Validate GPS coordinates.
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError(f"Invalid GPS coordinates for {truck_id}")

    previous_states = redis_client.hgetall(key)

    # Detect transitions.
    generated_events = []

    for location, fence in GEOFENCES.items():

        distance = distance_km(
            lat,
            lon,
            fence["latitude"],
            fence["longitude"]
        )

        inside = distance <= fence["radius_km"]

        previous_value = previous_states.get(location)

        if previous_value is None:
            was_inside = False
        else:
            was_inside = previous_value == "1"

        event_type = None

        if inside and not was_inside:
            event_type = "GEOFENCE_ENTER"

        elif was_inside and not inside:
            event_type = "GEOFENCE_EXIT"

        if event_type:

            generated_events.append({
                "truck_id": truck_id,
                "shipment_id": shipment_id,
                "location": location,
                "event_type": event_type,
                "timestamp": timestamp,
                "distance_km": round(distance, 3)
            })

        previous_states[location] = "1" if inside else "0"

    # Publish all transition events and wait for Kafka acknowledgements.
    for geo_event in generated_events:
        producer.send(
            SHIPMENT_TOPIC,
            geo_event
        ).get(timeout=30)

        logger.info(
            "%s | %s | %s",
            geo_event["truck_id"],
            geo_event["location"],
            geo_event["event_type"]
        )

    # Save latest GPS timestamp and fence statuses.
    # This occurs after publishing, so a failed publish won't advance state.
    redis_client.hset(
        key,
        mapping={
            "last_event_timestamp": event_epoch,
            **previous_states
        }
    )


# ---------------- MAIN LOOP ----------------

logger.info("FleetSense geofencing processor started.")
logger.info("Monitoring %s geofences.", len(GEOFENCES))

try:

    while running:

        records = consumer.poll(
            timeout_ms=1000,
            max_records=500
        )

        processed_in_poll = 0
        for partition_records in records.values():

            for message in partition_records:

                if not running:
                    break

                process_event(message.value)
                processed_in_poll += 1

        if processed_in_poll:
            redis_client.incrby(METRICS_STREAM_KEY, processed_in_poll)
        if records:
            consumer.commit()

except KeyboardInterrupt:
    logger.info("Keyboard interruption received.")

except Exception:
    logger.exception("Geofencing processor failed.")
    sys.exit(1)

finally:

    logger.info("Closing geofencing processor...")

    consumer.close()
    producer.close()
    redis_client.close()

    logger.info("Geofencing processor stopped.")
