
import json
import threading

from kafka import KafkaConsumer
from backend.alert_store import add_alert

def listen_for_alerts():
    consumer = KafkaConsumer(
        "temperature-alerts",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="fleetsense-api-alerts"
    )

    print("FastAPI alert listener started...")

    try:
        for message in consumer:
            alert = message.value
            add_alert(alert)
            print("API received alert:", alert)

    except Exception as error:
        print("Alert listener error:", error)

    finally:
        consumer.close()


def start_alert_listener():
    thread = threading.Thread(
        target=listen_for_alerts,
        daemon=True
    )
    thread.start()
