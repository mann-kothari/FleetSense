
import json
import threading
import logging
import time

from kafka import KafkaConsumer
from backend.alert_store import add_alert

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

shutdown_event = threading.Event()


def listen_for_alerts():
    consumer = None

    while not shutdown_event.is_set():
        try:
            if consumer is None:
                consumer = KafkaConsumer(
                    "temperature-alerts",
                    bootstrap_servers="localhost:9092",
                    value_deserializer=lambda value: json.loads(
                        value.decode("utf-8")
                    ),
                    auto_offset_reset="latest",
                    enable_auto_commit=False,
                    group_id="fleetsense-api-alerts",
                    max_poll_records=100
                )
                logging.info("FastAPI alert listener connected to Kafka.")

            records = consumer.poll(
                timeout_ms=1000,
                max_records=100
            )

            for partition, messages in records.items():
                for message in messages:
                    # Redis storage must succeed before Kafka commit.
                    add_alert(message.value)

            if records:
                consumer.commit()

        except Exception:
            logging.exception(
                "Alert processing failed. Retrying in 5 seconds."
            )

            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass
                consumer = None

            shutdown_event.wait(5)

    if consumer is not None:
        consumer.close()

    logging.info("FastAPI alert listener stopped.")


def start_alert_listener():
    shutdown_event.clear()

    thread = threading.Thread(
        target=listen_for_alerts,
        daemon=True,
        name="fleetsense-api-alert-listener"
    )
    thread.start()
