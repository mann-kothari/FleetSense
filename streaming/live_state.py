
import json
import logging
import signal
from datetime import datetime, timezone

import redis
from kafka import KafkaConsumer

KAFKA_SERVER = "localhost:9092"
REDIS_HOST = "localhost"
REDIS_PORT = 6379
METRICS_STREAM_KEY = "fleetsense:metrics:stream_processed_total"

CONSUMER_GROUP = "fleetsense-live-state"
TOPIC = "truck-telemetry"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("fleetsense-live-state")

running = True

r = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    decode_responses=True
)

r.ping()
logger.info("Redis connection successful")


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
    logger.info("Shutdown requested")


signal.signal(signal.SIGINT, stop_processor)
signal.signal(signal.SIGTERM, stop_processor)


def parse_timestamp(value):
    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc)


def update_truck_state(event):
    required = ["truck_id", "timestamp", "event_id"]

    if not all(field in event for field in required):
        logger.warning("Skipping invalid telemetry event: missing required field")
        return False

    truck_id = event["truck_id"]

    try:
        event_time = parse_timestamp(event["timestamp"])
    except (ValueError, TypeError):
        logger.warning("Skipping invalid timestamp for %s", truck_id)
        return False

    key = f"fleetsense:truck:{truck_id}"
    event_id = event["event_id"]

    # Atomically reject duplicate and older events.
    script = """
    local existing = redis.call('GET', KEYS[1])

    if existing then
        local state = cjson.decode(existing)

        if state['event_id'] == ARGV[2] then
            return 0
        end

        if state['timestamp'] >= ARGV[1] then
            return 0
        end
    end

    redis.call('SET', KEYS[1], ARGV[3])
    redis.call('SADD', KEYS[2], ARGV[4])

    return 1
    """

    state = {
        **event,
        "last_updated": datetime.now(timezone.utc).isoformat()
    }

    result = r.eval(
        script,
        2,
        key,
        "fleetsense:trucks",
        event_time.isoformat(),
        event_id,
        json.dumps(state),
        truck_id
    )

    if result == 1:
        logger.info(
            "Redis updated: %s | Temperature: %s C",
            truck_id,
            event.get("temperature_c")
        )
    else:
        logger.debug(
            "Ignored duplicate or older event: %s",
            event_id
        )

    return True


logger.info("FleetSense Redis live-state processor started")

try:
    while running:
        records = consumer.poll(
            timeout_ms=1000,
            max_records=500
        )

        processed_in_poll = 0
        for messages in records.values():
            for message in messages:
                update_truck_state(message.value)
                processed_in_poll += 1

        # Count records handled by this consumer, then commit offsets.
        if processed_in_poll:
            r.incrby(METRICS_STREAM_KEY, processed_in_poll)
        if records:
            consumer.commit()

except Exception:
    logger.exception("Live-state processor failed")

finally:
    consumer.close()
    r.close()
    logger.info("Live-state processor stopped")
