import csv
import json
import logging
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError

PROJECT_ROOT = Path(__file__).resolve().parents[2]

ORDERS_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "orders_processed_20261129_142704_670212.csv"
)

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "ecommerce.orders"
BATCH_SIZE = 100
DELAY_SECONDS = 0.05
MAX_EVENTS = 100

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
    )


def publish_orders():
    if not ORDERS_FILE.exists():
        raise FileNotFoundError(f"Orders file not found: {ORDERS_FILE}")

    producer = create_producer()
    published = 0
    failed = 0

    try:
        with ORDERS_FILE.open("r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)

            for row in reader:
                if published >= MAX_EVENTS:
                    break
                order_id = row.get("order_id")

                if not order_id:
                    logger.warning("Skipping record without order_id")
                    failed += 1
                    continue

                event = {
                    "event_id": order_id,
                    "event_type": "ORDER_CREATED",
                    "source": "olist",
                    "event_timestamp": row.get("order_purchase_timestamp"),
                    "data": row,
                }

                try:
                    future = producer.send(
                        KAFKA_TOPIC,
                        key=order_id,
                        value=event,
                    )
                    future.get(timeout=30)
                    published += 1

                    if published % BATCH_SIZE == 0:
                        logger.info("Published %s order events", published)
                        time.sleep(DELAY_SECONDS)

                except (KafkaError, Exception):
                    failed += 1
                    logger.exception("Failed to publish order: %s", order_id)

        producer.flush()

    finally:
        producer.close()

    logger.info("PRODUCER COMPLETED")
    logger.info("Published: %s", published)
    logger.info("Failed: %s", failed)

    return published, failed


if __name__ == "__main__":
    publish_orders()
