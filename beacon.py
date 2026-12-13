import json
import os
import time

from pathlib import Path
import requests

URL = "https://cdefohsbowuuafbohiyc.supabase.co/functions/v1/coding-grader"

HEAD = {
    "apikey": "sb_publishable_RxOKU9t5jG9o3rRtkCRcAw_cbHu76vP",
    "Content-Type": "application/json"
}

HACK = 1
TEAM = 6
KEY = os.environ.get("FLEETSENSE_BEACON_KEY")

if not KEY:
    raise RuntimeError("FLEETSENSE_BEACON_KEY is not set")

# Kafka and Redis measurements are sampled between beacon sends.
_kafka_previous_offsets = None
_kafka_previous_time = None
_redis_previous_writes = None
_redis_previous_time = None
_stream_previous_total = None
_stream_previous_time = None

def get_kafka_metrics():
    """Read real Kafka offsets and consumer lag from the running Docker broker."""
    import subprocess

    command = [
        "docker", "exec", "fleetsense-kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "localhost:9092",
        "--all-groups", "--describe"
    ]
    result = subprocess.run(
        command, capture_output=True, text=True, timeout=15, check=True
    )
    output = result.stdout

    # Each data row:
    # GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID HOST CLIENT-ID
    group_lags = {}
    unique_topic_offsets = {}
    inactive_groups = set()

    for line in output.splitlines():
        stripped = line.strip()
        if not stripped:
            continue

        if stripped.startswith("Consumer group '") and "has no active members" in stripped:
            inactive_groups.add(stripped.split("'")[1])
            continue

        parts = stripped.split()
        if len(parts) < 6 or parts[0] == "GROUP":
            continue

        group, topic = parts[0], parts[1]
        try:
            partition = int(parts[2])
            log_end_offset = int(parts[4])
            lag = int(parts[5])
        except (ValueError, IndexError):
            continue

        # Deduplicate topic/partition rows because several groups read the same topic.
        unique_topic_offsets[(topic, partition)] = log_end_offset
        group_lags[group] = group_lags.get(group, 0) + lag

    # Ignore groups explicitly reported as having no active members.
    active_group_lags = [
        lag for group, lag in group_lags.items()
        if group not in inactive_groups
    ]
    if not unique_topic_offsets:
        raise RuntimeError("Kafka consumer-group output contained no offset rows")

    global _kafka_previous_offsets, _kafka_previous_time
    now = time.monotonic()
    current_offsets = dict(unique_topic_offsets)
    kafka_eps = 0.0

    if _kafka_previous_offsets is not None and _kafka_previous_time is not None:
        elapsed = max(now - _kafka_previous_time, 0.001)
        delta = sum(
            max(0, offset - _kafka_previous_offsets.get(key, offset))
            for key, offset in current_offsets.items()
        )
        kafka_eps = round(delta / elapsed, 2)

    _kafka_previous_offsets = current_offsets
    _kafka_previous_time = now

    # Report the largest active group's total lag as the bottleneck indicator.
    active_lag = max(active_group_lags, default=0)

    return {
        "kafka_eps": kafka_eps,
        "lag": active_lag,
        "partitions": 3
    }



def get_redis_write_rate():
    """Measure Redis writes/sec from the change in total_writes_processed."""
    import subprocess

    command = [
        "docker", "exec", "fleetsense-redis",
        "redis-cli", "INFO", "stats"
    ]
    result = subprocess.run(
        command, capture_output=True, text=True, timeout=10, check=True
    )

    total_writes = None
    for line in result.stdout.splitlines():
        if line.startswith("total_writes_processed:"):
            total_writes = int(line.split(":", 1)[1].strip())
            break

    if total_writes is None:
        raise RuntimeError("Redis INFO stats did not contain total_writes_processed")

    global _redis_previous_writes, _redis_previous_time
    now = time.monotonic()
    writes_per_sec = 0.0

    if _redis_previous_writes is not None and _redis_previous_time is not None:
        elapsed = max(now - _redis_previous_time, 0.001)
        delta = max(0, total_writes - _redis_previous_writes)
        writes_per_sec = round(delta / elapsed, 2)

    _redis_previous_writes = total_writes
    _redis_previous_time = now
    return writes_per_sec



def get_stream_metrics():
    """Measure records handled by the four streaming consumers."""
    import subprocess

    result = subprocess.run(
        ["docker", "exec", "fleetsense-redis", "redis-cli", "GET",
         "fleetsense:metrics:stream_processed_total"],
        capture_output=True, text=True, timeout=10, check=True
    )
    raw = result.stdout.strip()
    current_total = int(raw) if raw else 0

    global _stream_previous_total, _stream_previous_time
    now = time.monotonic()
    stream_eps = 0.0

    if _stream_previous_total is not None and _stream_previous_time is not None:
        elapsed = max(now - _stream_previous_time, 0.001)
        delta = max(0, current_total - _stream_previous_total)
        stream_eps = round(delta / elapsed, 2)

    _stream_previous_total = current_total
    _stream_previous_time = now
    return stream_eps, current_total


def get_metrics():
    metrics_file = Path(__file__).resolve().parent / "runtime_metrics.json"

    try:
        data = json.loads(metrics_file.read_text(encoding="utf-8"))

        # Reject stale simulator measurements.
        if time.time() - data["updated_at_unix"] > 5:
            raise RuntimeError("Simulator metrics are stale")

        kafka = get_kafka_metrics()
        redis_writes_ps = get_redis_write_rate()
        stream_eps, processed_total = get_stream_metrics()

        return {
            "sim_eps": data["sim_eps"],
            "kafka_eps": kafka["kafka_eps"],
            "partitions": kafka["partitions"],
            "stream_eps": stream_eps,
            "lag": kafka["lag"],
            "hot_writes_ps": redis_writes_ps,
            "ai_scored_ps": 0,
            "ai_p95_ms": 0,
            "e2e_p95_ms": 0,
            "ws_clients": 0,
            "gold_rows": 0,
            "dq_checks": 0,
            "produced_total": data["produced_total"],
            "processed_total": processed_total
        }

    except Exception as exc:
        print("Metrics read error:", exc)
        return None


def beacon(metrics):
    if metrics is None:
        return
    response = requests.post(
        URL,
        headers=HEAD,
        timeout=5,
        json={
            "action": "hack_beacon",
            "hack": HACK,
            "team": TEAM,
            "key": KEY,
            "m": metrics
        }
    )
    response.raise_for_status()
    print("Beacon accepted:", response.status_code, response.text)

if __name__ == "__main__":
    while True:
        try:
            beacon(get_metrics())
        except Exception as exc:
            print("Beacon error:", exc)

        time.sleep(10)