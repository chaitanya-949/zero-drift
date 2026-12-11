
import json
import logging

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition

from storage.silver_repository import insert_event


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "ad-events-raw"
CONSUMER_GROUP = "adpulse-python-consumer"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


def create_consumer():
    """Create a Kafka consumer with manual offset commits."""

    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=1,
        value_deserializer=lambda value: json.loads(value.decode("utf-8"))
    )


def process_event(message, consumer):
    """Store an event in PostgreSQL and commit its Kafka offset."""

    event = message.value

    logger.info(
        "Received event: %s | Partition: %s | Offset: %s",
        event.get("event_id"),
        message.partition,
        message.offset
    )

    # First, store the event in PostgreSQL.
    inserted = insert_event(event)

    if inserted:
        logger.info("Event inserted into PostgreSQL: %s", event["event_id"])
    else:
        logger.info("Duplicate event ignored: %s", event["event_id"])

    # Commit only after the database operation succeeds.
    topic_partition = TopicPartition(
        message.topic,
        message.partition
    )

    consumer.commit({
        topic_partition: OffsetAndMetadata(message.offset + 1, "")
    })

    logger.info(
        "Kafka offset committed: %s",
        message.offset + 1
    )


def main():
    consumer = create_consumer()

    logger.info("AdPulse consumer started")
    logger.info("Listening to topic: %s", KAFKA_TOPIC)

    try:
        for message in consumer:
            process_event(message, consumer)

    except KeyboardInterrupt:
        logger.info("Consumer stopped by user")

    except Exception:
        logger.exception(
            "Event processing failed. The failed event's offset "
            "was not intentionally committed."
        )

    finally:
        consumer.close()
        logger.info("Kafka consumer closed")


if __name__ == "__main__":
    main()
