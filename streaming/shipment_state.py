import hashlib
import json
import logging
import signal
import sys
from datetime import datetime, timezone

import redis
from kafka import KafkaConsumer

KAFKA_SERVER = "localhost:9092"
TOPIC = "shipment-events"
CONSUMER_GROUP = "fleetsense-shipment-state"
REDIS_HOST = "localhost"
REDIS_PORT = 6379
METRICS_STREAM_KEY = "fleetsense:metrics:stream_processed_total"
MAX_EVENTS_PER_SHIPMENT = 100

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger("fleetsense-shipment-state")

running = True

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    decode_responses=True
)
redis_client.ping()

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_SERVER,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    group_id=CONSUMER_GROUP,
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    max_poll_records=500
)


def stop_processor(signum, frame):
    global running
    running = False
    logger.info("Shutdown requested.")


signal.signal(signal.SIGINT, stop_processor)
signal.signal(signal.SIGTERM, stop_processor)


def parse_event_time(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def infer_shipment_status(event, previous_status="UNKNOWN"):
    """Map simulator and geofence events to a shipment lifecycle status."""
    event_type = str(event.get("event_type", "")).upper()
    location = event.get("location")

    event_statuses = {
        "SHIPMENT_CREATED": "CREATED",
        "PICKUP_COMPLETED": "PICKED_UP",
        "TRUCK_DEPARTED": "IN_TRANSIT",
        "DELIVERY_ARRIVED": "ARRIVED",
        "DELIVERY_COMPLETED": "DELIVERED",
    }

    if event_type in event_statuses:
        return event_statuses[event_type]

    # Geofence-derived milestones for the configured Mumbai-Pune route.
    if location == "MUMBAI_WAREHOUSE" and event_type == "GEOFENCE_ENTER":
        return "AT_ORIGIN"
    if location == "MUMBAI_WAREHOUSE" and event_type == "GEOFENCE_EXIT":
        return "IN_TRANSIT"
    if location == "PUNE_CUSTOMER" and event_type == "GEOFENCE_ENTER":
        return "ARRIVED"
    if location == "PUNE_CUSTOMER" and event_type == "GEOFENCE_EXIT":
        return "LEFT_DESTINATION_GEOFENCE"

    # Door events and unrecognized events do not change shipment lifecycle.
    return previous_status or "UNKNOWN"


def store_shipment_event(event):
    required = ["shipment_id", "truck_id", "event_type", "timestamp"]
    if not all(event.get(field) for field in required):
        logger.warning("Skipping shipment event: missing required fields: %s", event)
        return

    shipment_id = str(event["shipment_id"])
    event_time = parse_event_time(event["timestamp"])
    event_epoch = event_time.timestamp()

    latest_key = f"fleetsense:shipment:{shipment_id}:latest"
    previous_record = redis_client.get(latest_key)
    previous_status = "UNKNOWN"

    if previous_record:
        try:
            previous_status = json.loads(previous_record).get(
                "shipment_status", "UNKNOWN"
            )
        except (TypeError, json.JSONDecodeError):
            logger.warning("Could not read previous status for %s", shipment_id)

    enriched = {
        **event,
        "shipment_status": infer_shipment_status(event, previous_status),
        "event_timestamp_epoch": event_epoch,
        "processed_at": datetime.now(timezone.utc).isoformat()
    }

    # Geofence events do not currently carry event_id. A stable hash makes
    # replaying the same Kafka record idempotent in Redis.
    fingerprint_source = json.dumps(event, sort_keys=True, separators=(",", ":"))
    fingerprint = hashlib.sha256(fingerprint_source.encode("utf-8")).hexdigest()

    events_key = f"fleetsense:shipment:{shipment_id}:events"
    dedupe_key = f"fleetsense:shipment-event:{fingerprint}"

    script = """
    if redis.call('SET', KEYS[3], '1', 'NX') == false then
        return 0
    end

    redis.call('LPUSH', KEYS[2], ARGV[1])
    redis.call('LTRIM', KEYS[2], 0, ARGV[2] - 1)

    local existing = redis.call('GET', KEYS[1])
    local should_update_latest = true

    if existing then
        local previous = cjson.decode(existing)
        local previous_epoch = tonumber(previous['event_timestamp_epoch']) or 0
        local incoming_epoch = tonumber(ARGV[3]) or 0
        if incoming_epoch < previous_epoch then
            should_update_latest = false
        end
    end

    if should_update_latest then
        redis.call('SET', KEYS[1], ARGV[1])
    end

    redis.call('SADD', KEYS[4], ARGV[4])
    return 1
    """

    result = redis_client.eval(
        script,
        4,
        latest_key,
        events_key,
        dedupe_key,
        "fleetsense:shipments",
        json.dumps(enriched, default=str),
        MAX_EVENTS_PER_SHIPMENT,
        event_epoch,
        shipment_id
    )

    if result:
        logger.info(
            "Shipment event stored | %s | %s | %s",
            shipment_id,
            enriched["event_type"],
            enriched["shipment_status"]
        )


logger.info("FleetSense shipment-state consumer started.")

try:
    while running:
        records = consumer.poll(timeout_ms=1000, max_records=500)

        processed_in_poll = 0
        for partition_records in records.values():
            for message in partition_records:
                if not running:
                    break
                store_shipment_event(message.value)
                processed_in_poll += 1

        # Count records handled by this consumer, then commit offsets.
        if processed_in_poll:
            redis_client.incrby(METRICS_STREAM_KEY, processed_in_poll)

        # Commit only after all events in this poll were processed.
        if records:
            consumer.commit()

except Exception:
    logger.exception("Shipment-state consumer failed.")
    sys.exit(1)

finally:
    logger.info("Closing shipment-state consumer...")
    consumer.close()
    redis_client.close()
    logger.info("Shipment-state consumer stopped.")
