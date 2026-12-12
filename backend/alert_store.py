
from threading import Lock

alerts = []
_alert_lock = Lock()

def add_alert(alert: dict):
    with _alert_lock:
        alerts.append(alert)

        # Keep the latest 500 alerts
        if len(alerts) > 500:
            del alerts[:-500]

def get_alerts():
    with _alert_lock:
        return list(reversed(alerts))
