import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from ingestion.aws.s3_uploader import S3Uploader

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BUCKET_NAME = "olist-ecommerce-data-lake-2026"
KAFKA_TOPIC = "ecommerce.orders"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
CONSUMER_GROUP = "ecommerce-s3-bronze-consumer"

BATCH_SIZE = 100
MAX_EVENTS = 100
POLL_TIMEOUT_MS = 2000

OUTPUT_DIR = PROJECT_ROOT / "streaming" / "data" / "bronze"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def create_consumer():
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=10000,
        max_poll_records=BATCH_SIZE,
    )


def save_batch(events, consumer, uploader):
    if not events:
        return 0

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    batch_timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    filename = f"orders_stream_{batch_timestamp}.jsonl"
    local_path = OUTPUT_DIR / filename

    with local_path.open("w", encoding="utf-8") as file:
        for event in events:
            file.write(json.dumps(event, ensure_ascii=False) + "\n")

    s3_key = f"bronze/streaming/orders/{filename}"

    result = uploader.upload_file(local_path, s3_key)

    if result["status"] != "SUCCESS":
        raise RuntimeError("S3 upload was not successful")

    # Commit offsets only after the S3 upload has been verified.
    consumer.commit()

    logger.info(
        "Batch uploaded | events=%s | s3_key=%s | bytes=%s",
        len(events),
        s3_key,
        result["size_bytes"],
    )

    return len(events)


def run_consumer():
    consumer = create_consumer()
    uploader = S3Uploader(
        bucket_name=BUCKET_NAME,
        region_name="ap-south-1",
        profile_name="olist-project",
    )

    events = []
    total_processed = 0

    try:
        logger.info("Listening to Kafka topic: %s", KAFKA_TOPIC)

        for message in consumer:
            events.append(message.value)

            if len(events) >= BATCH_SIZE:
                total_processed += save_batch(events, consumer, uploader)
                events.clear()

            if total_processed >= MAX_EVENTS:
                break

        if events and total_processed < MAX_EVENTS:
            total_processed += save_batch(events, consumer, uploader)
            events.clear()

    except (KafkaError, Exception):
        logger.exception("Kafka consumer failed")

    finally:
        consumer.close()

    logger.info("CONSUMER COMPLETED")
    logger.info("Total events uploaded: %s", total_processed)


if __name__ == "__main__":
    run_consumer()
