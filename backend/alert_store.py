import json
import redis

redis_client = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True,
    socket_connect_timeout=3,
    socket_timeout=3
)

ALERTS_KEY = "fleetsense:alerts"
MAX_ALERTS = 500


def add_alert(alert: dict):
    """
    Store an alert in Redis.
    Keep only the latest 500 alerts.
    """
    alert_json = json.dumps(alert, ensure_ascii=False)

    pipeline = redis_client.pipeline()
    pipeline.lpush(ALERTS_KEY, alert_json)
    pipeline.ltrim(ALERTS_KEY, 0, MAX_ALERTS - 1)
    pipeline.execute()


def get_alerts():
    """
    Return the latest alerts, newest first.
    """
    stored_alerts = redis_client.lrange(
        ALERTS_KEY, 0, MAX_ALERTS - 1
    )

    return [json.loads(alert) for alert in stored_alerts]