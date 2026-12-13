
import json
import logging
import signal
import sys
from datetime import datetime, timezone

import redis
from kafka import KafkaConsumer, KafkaProducer

# ---------------- CONFIGURATION ----------------

BOOTSTRAP_SERVERS = "localhost:9092"
TELEMETRY_TOPIC = "truck-telemetry"
ALERT_TOPIC = "temperature-alerts"

REDIS_HOST = "localhost"
REDIS_PORT = 6379
METRICS_STREAM_KEY = "fleetsense:metrics:stream_processed_total"

MIN_SAFE_TEMP = 2.0
MAX_SAFE_TEMP = 8.0
SUSTAINED_SECONDS = 300

CONSUMER_GROUP = "fleetsense-temperature-monitor"

# ---------------- LOGGING ----------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger("FleetSense.TemperatureMonitor")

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


# ---------------- HELPERS ----------------

def parse_timestamp(value):
    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc)


def state_key(truck_id):
    return f"fleetsense:temperature:{truck_id}"


def is_duplicate_or_old(event):
    """
    Reject events older than the latest event processed for this truck.
    """
    truck_id = event["truck_id"]
    event_time = parse_timestamp(event["timestamp"]).timestamp()

    previous = redis_client.hget(
        state_key(truck_id),
        "last_event_timestamp"
    )

    if previous is not None and event_time <= float(previous):
        return True

    return False


def save_event_timestamp(event):
    truck_id = event["truck_id"]

    redis_client.hset(
        state_key(truck_id),
        "last_event_timestamp",
        parse_timestamp(event["timestamp"]).timestamp()
    )


def publish_alert(alert):
    """
    Wait for Kafka acknowledgement before returning.
    """
    future = producer.send(ALERT_TOPIC, alert)
    future.get(timeout=30)

    logger.warning(
        "ALERT | %s | %s",
        alert["truck_id"],
        alert["event_type"]
    )


# ---------------- TEMPERATURE PROCESSING ----------------

def process_event(event):
    truck_id = event["truck_id"]
    temperature = float(event["temperature_c"])
    event_timestamp = parse_timestamp(event["timestamp"])
    event_epoch = event_timestamp.timestamp()

    key = state_key(truck_id)

    if is_duplicate_or_old(event):
        return

    current_state = redis_client.hgetall(key)

    outside_range = (
        temperature < MIN_SAFE_TEMP
        or temperature > MAX_SAFE_TEMP
    )

    if outside_range:

        if not current_state.get("excursion_active") == "1":

            redis_client.hset(
                key,
                mapping={
                    "excursion_active": "1",
                    "excursion_started_at": event_epoch,
                    "sustained_alert_sent": "0"
                }
            )

            publish_alert({
                "truck_id": truck_id,
                "event_type": "TEMPERATURE_EXCURSION_STARTED",
                "temperature_c": temperature,
                "timestamp": event["timestamp"],
                "message": (
                    "Temperature outside safe range of 2-8 C"
                )
            })

        current_state = redis_client.hgetall(key)

        started_at = float(
            current_state["excursion_started_at"]
        )

        duration = event_epoch - started_at

        if (
            duration >= SUSTAINED_SECONDS
            and current_state.get("sustained_alert_sent") != "1"
        ):

            publish_alert({
                "truck_id": truck_id,
                "event_type": "SUSTAINED_TEMPERATURE_EXCURSION",
                "temperature_c": temperature,
                "duration_seconds": duration,
                "timestamp": event["timestamp"],
                "message": "Excursion continued for 5 minutes"
            })

            redis_client.hset(
                key,
                "sustained_alert_sent",
                "1"
            )

    else:

        if current_state.get("excursion_active") == "1":

            started_at = float(
                current_state["excursion_started_at"]
            )

            duration = max(0, event_epoch - started_at)

            publish_alert({
                "truck_id": truck_id,
                "event_type": "TEMPERATURE_RECOVERED",
                "temperature_c": temperature,
                "duration_seconds": duration,
                "timestamp": event["timestamp"],
                "message": "Temperature returned to safe range"
            })

            redis_client.hset(
                key,
                mapping={
                    "excursion_active": "0",
                    "sustained_alert_sent": "0"
                }
            )

    save_event_timestamp(event)


# ---------------- MAIN LOOP ----------------

logger.info("FleetSense temperature monitor started.")
logger.info("Safe temperature range: %.1f C to %.1f C",
            MIN_SAFE_TEMP, MAX_SAFE_TEMP)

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
    logger.exception("Temperature monitor failed.")
    sys.exit(1)

finally:
    logger.info("Closing temperature monitor...")

    consumer.close()
    producer.close()
    redis_client.close()

    logger.info("Temperature monitor stopped.")
