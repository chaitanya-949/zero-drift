
import json
import logging

from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata, TopicPartition
from pydantic import ValidationError

from processing.validator import validate_event
from storage.silver_repository import insert_event


# --------------------------------------------------
# Configuration
# --------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

KAFKA_TOPIC = "ad-events-raw"
DLQ_TOPIC = "ad-events-dlq"

CONSUMER_GROUP = "adpulse-python-consumer"


# --------------------------------------------------
# Logging
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# Kafka Consumer
# --------------------------------------------------

def create_consumer():
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=1
    )


# --------------------------------------------------
# DLQ Producer
# --------------------------------------------------

def create_dlq_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )


# --------------------------------------------------
# Kafka Offset Commit
# --------------------------------------------------

def commit_message(message, consumer):
    topic_partition = TopicPartition(
        message.topic,
        message.partition
    )

    consumer.commit({
        topic_partition: OffsetAndMetadata(
            message.offset + 1,
            ""
        )
    })

    logger.info(
        "Kafka offset committed | Partition: %s | Offset: %s",
        message.partition,
        message.offset + 1
    )


# --------------------------------------------------
# Send Invalid Events to Dead Letter Queue
# --------------------------------------------------

def send_to_dlq(message, original_event, error, error_type, dlq_producer):

    dlq_record = {
        "original_event": original_event,
        "error_type": error_type,
        "error_message": str(error),
        "source_topic": message.topic,
        "source_partition": message.partition,
        "source_offset": message.offset
    }

    # Wait for Kafka acknowledgement before committing
    future = dlq_producer.send(
        DLQ_TOPIC,
        value=dlq_record
    )

    metadata = future.get(timeout=10)

    logger.warning(
        "Event sent to DLQ | Error: %s | Partition: %s | Offset: %s",
        error_type,
        metadata.partition,
        metadata.offset
    )


# --------------------------------------------------
# Process Individual Kafka Message
# --------------------------------------------------

def process_event(message, consumer, dlq_producer):

    logger.info(
        "Received event | Topic: %s | Partition: %s | Offset: %s",
        message.topic,
        message.partition,
        message.offset
    )

    # ----------------------------------------------
    # Step 1: Parse JSON
    # ----------------------------------------------

    try:
        raw_event = message.value.decode("utf-8")
        event = json.loads(raw_event)

    except (UnicodeDecodeError, json.JSONDecodeError) as error:

        logger.warning("Invalid JSON received")

        send_to_dlq(
            message=message,
            original_event=message.value.decode("utf-8", errors="replace"),
            error=error,
            error_type="JSONParseError",
            dlq_producer=dlq_producer
        )

        # Commit only after successful DLQ publishing
        commit_message(message, consumer)
        return

    # ----------------------------------------------
    # Step 2: Validate Event Using Pydantic
    # ----------------------------------------------

    try:
        validated_event = validate_event(event)

    except ValidationError as error:

        logger.warning(
            "Event validation failed | Event ID: %s",
            event.get("event_id") if isinstance(event, dict) else None
        )

        send_to_dlq(
            message=message,
            original_event=event,
            error=error,
            error_type="ValidationError",
            dlq_producer=dlq_producer
        )

        # Commit only after successful DLQ publishing
        commit_message(message, consumer)
        return

    # ----------------------------------------------
    # Step 3: Insert Validated Event into PostgreSQL
    # ----------------------------------------------

    inserted = insert_event(validated_event)

    if inserted:
        logger.info(
            "Event inserted into PostgreSQL: %s",
            validated_event["event_id"]
        )
    else:
        logger.info(
            "Duplicate event ignored: %s",
            validated_event["event_id"]
        )

    # ----------------------------------------------
    # Step 4: Commit Kafka Offset
    # ----------------------------------------------

    # Commit only after the database operation succeeds
    commit_message(message, consumer)


# --------------------------------------------------
# Main Application
# --------------------------------------------------

def main():

    consumer = create_consumer()
    dlq_producer = create_dlq_producer()

    logger.info("AdPulse consumer started")
    logger.info("Listening to topic: %s", KAFKA_TOPIC)
    logger.info("Invalid events will be sent to: %s", DLQ_TOPIC)

    try:
        for message in consumer:

            try:
                process_event(
                    message,
                    consumer,
                    dlq_producer
                )

            except Exception:
                logger.exception(
                    "Processing failed. The current event was not intentionally committed."
                )

                # Stop processing so the failed event can be retried
                break

    except KeyboardInterrupt:
        logger.info("Consumer stopped by user")

    finally:
        consumer.close()
        dlq_producer.flush()
        dlq_producer.close()

        logger.info("Kafka consumer and DLQ producer closed")


# --------------------------------------------------
# Entry Point
# --------------------------------------------------

if __name__ == "__main__":
    main()
