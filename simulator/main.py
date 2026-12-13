
import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from kafka import KafkaProducer, DefaultSerializer, JsonSerializer

BOOTSTRAP = "localhost:9092"
TELEMETRY_TOPIC = "truck-telemetry"
SHIPMENT_TOPIC = "shipment-events"
METRICS_FILE = Path(__file__).resolve().parent.parent / "runtime_metrics.json"

ROUTE = {
    "latitude": 19.0760,
    "longitude": 72.8777,
}

SHIPMENT_EVENT_TYPES = [
    "SHIPMENT_CREATED",
    "PICKUP_COMPLETED",
    "TRUCK_DEPARTED",
    "DELIVERY_ARRIVED",
    "DELIVERY_COMPLETED",
    "DOOR_OPENED",
    "DOOR_CLOSED",
]


def timestamp_string(value):
    return value.isoformat()


def build_telemetry(truck_id, shipment_id):
    now = datetime.now(timezone.utc)

    # Occasionally create an old event timestamp.
    is_late = random.random() < 0.02
    event_time = now - timedelta(
        seconds=random.randint(10, 120)
    ) if is_late else now

    # Add realistic GPS noise.
    latitude = ROUTE["latitude"] + random.uniform(-0.01, 0.01)
    longitude = ROUTE["longitude"] + random.uniform(-0.01, 0.01)

    # Occasionally simulate a temperature anomaly.
    temperature = random.uniform(3.0, 7.0)
    if random.random() < 0.02:
        temperature = random.choice([
            random.uniform(8.5, 12.0),
            random.uniform(-1.0, 1.5)
        ])

    return {
        "event_id": str(uuid.uuid4()),
        "truck_id": truck_id,
        "shipment_id": shipment_id,
        "timestamp": timestamp_string(event_time),
        "latitude": round(latitude, 6),
        "longitude": round(longitude, 6),
        "speed_kmph": round(random.uniform(0, 80), 2),
        "temperature_c": round(temperature, 2),
        "humidity": random.randint(45, 85),
        "door_open": random.random() < 0.03,
        "fuel_level": round(random.uniform(20, 100), 2),
        "engine_status": "ON",
        "route_id": "MUM_PUN_01",
        "event_type": "TELEMETRY",
        "is_late": is_late,
    }


def build_shipment_event(truck_id, shipment_id):
    now = datetime.now(timezone.utc)

    is_late = random.random() < 0.02
    event_time = now - timedelta(
        seconds=random.randint(10, 120)
    ) if is_late else now

    return {
        "event_id": str(uuid.uuid4()),
        "truck_id": truck_id,
        "shipment_id": shipment_id,
        "timestamp": timestamp_string(event_time),
        "event_type": random.choice(SHIPMENT_EVENT_TYPES),
        "route_id": "MUM_PUN_01",
        "is_late": is_late,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=int, default=100,
                        help="Total events per second across both topics")
    parser.add_argument("--duration", type=int, default=60,
                        help="Run duration in seconds")
    parser.add_argument("--trucks", type=int, default=20)
    parser.add_argument("--duplicate-rate", type=float, default=0.01,
                        help="Fraction of events duplicated")
    args = parser.parse_args()

    if args.rate <= 0 or args.duration <= 0 or args.trucks <= 0:
        parser.error("rate, duration and trucks must be positive")

    if not 0 <= args.duplicate_rate <= 1:
        parser.error("duplicate-rate must be between 0 and 1")

    
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,

        # Native kafka-python 3.x serializers
        key_serializer=DefaultSerializer(),
        value_serializer=JsonSerializer(),

        # Reliable, idempotent production
        enable_idempotence=True,
        acks="all",
        retries = 10,

        # Batching and compression
        linger_ms=10,
        batch_size=65536,
        compression_type="gzip",

        # Connection and delivery handling
        max_in_flight_requests_per_connection=5,
        delivery_timeout_ms=120000,
        request_timeout_ms=30000,
    )


    trucks = [
        (f"TRUCK_{i:03}", f"SHIP_{i:04}")
        for i in range(1, args.trucks + 1)
    ]

    total_target = args.rate * args.duration
    telemetry_count = 0
    shipment_count = 0
    duplicate_count = 0
    submitted_count = 0
    acknowledged_count = 0
    failed_count = 0
    start = time.monotonic()
    next_report = start + 5
    next_metrics_write = start
    previous_window_count = 0
    previous_window_time = start

    def on_delivery_success(_metadata):
        nonlocal acknowledged_count
        acknowledged_count += 1

    def on_delivery_error(_error):
        nonlocal failed_count
        failed_count += 1

    def send_event(topic, truck_id, event):
        nonlocal submitted_count
        future = producer.send(topic, key=truck_id, value=event)
        future.add_callback(on_delivery_success)
        future.add_errback(on_delivery_error)
        submitted_count += 1

    def write_metrics(current_time):
        nonlocal next_metrics_write, previous_window_count, previous_window_time
        if current_time < next_metrics_write:
            return
        window_seconds = max(current_time - previous_window_time, 0.001)
        current_original_count = telemetry_count + shipment_count
        window_events = current_original_count - previous_window_count
        metrics = {
            "sim_eps": round(window_events / window_seconds, 2),
            "produced_total": acknowledged_count,
            "simulator_submitted_total": submitted_count,
            "simulator_failed_total": failed_count,
            "telemetry_total": telemetry_count,
            "shipment_total": shipment_count,
            "duplicate_total": duplicate_count,
            "updated_at_unix": time.time()
        }
        # Use a process-specific temporary file and retry transient Windows locks.
        temp_file = METRICS_FILE.with_name(
            f"{METRICS_FILE.stem}.{os.getpid()}.tmp"
        )
        temp_file.write_text(json.dumps(metrics), encoding="utf-8")
        last_error = None
        for attempt in range(8):
            try:
                os.replace(temp_file, METRICS_FILE)
                last_error = None
                break
            except PermissionError as exc:
                last_error = exc
                time.sleep(0.1 * (attempt + 1))
        if last_error is not None:
            raise last_error
        previous_window_count = current_original_count
        previous_window_time = current_time
        next_metrics_write = current_time + 1

    print(f"Starting FleetSense simulator")
    print(f"Target: {args.rate:,} events/sec")
    print(f"Duration: {args.duration} sec")
    print(f"Trucks: {args.trucks}")
    print(f"Target total: {total_target:,} events")

    try:
        for sequence in range(total_target):
            # Pace the total number of events across both streams.
            target_time = start + (sequence / args.rate)
            delay = target_time - time.monotonic()

            if delay > 0:
                time.sleep(delay)

            truck_id, shipment_id = random.choice(trucks)

            # 90% telemetry, 10% shipment lifecycle events.
            if random.random() < 0.90:
                topic = TELEMETRY_TOPIC
                event = build_telemetry(truck_id, shipment_id)
                telemetry_count += 1
            else:
                topic = SHIPMENT_TOPIC
                event = build_shipment_event(truck_id, shipment_id)
                shipment_count += 1

            send_event(topic, truck_id, event)

            # Send an identical event again to simulate duplication.
            if random.random() < args.duplicate_rate:
                send_event(topic, truck_id, event)
                duplicate_count += 1

            now = time.monotonic()
            write_metrics(now)
            if now >= next_report:
                elapsed = now - start
                actual_rate = (telemetry_count + shipment_count) / elapsed
                print(
                    f"Elapsed={elapsed:.1f}s | "
                    f"Telemetry={telemetry_count} | "
                    f"Shipment={shipment_count} | "
                    f"Duplicates={duplicate_count} | "
                    f"Rate={actual_rate:.1f} events/sec"
                )
                next_report = now + 5

        print("Waiting for Kafka to acknowledge pending messages...")
        producer.flush(timeout=120)
        write_metrics(time.monotonic())

    finally:
        producer.close(timeout=120)

    elapsed = time.monotonic() - start

    print("\n========== SIMULATION SUMMARY ==========")
    print(f"Telemetry events: {telemetry_count:,}")
    print(f"Shipment events: {shipment_count:,}")
    print(f"Duplicate copies: {duplicate_count:,}")
    print(f"Total published copies: {telemetry_count + shipment_count + duplicate_count:,}")
    print(f"Elapsed time: {elapsed:.2f} seconds")
    print(f"Average original event rate: {(telemetry_count + shipment_count) / elapsed:.2f}/sec")


if __name__ == "__main__":
    main()
