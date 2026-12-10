"""Publish advertising events to Kafka."""



import json
from datetime import datetime, timezone

from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "ad-events-raw"


def create_event():
    """Create a sample advertisement event."""
    return {
        "event_id": "evt_python_001",
        "event_type": "impression",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "source": "dsp_01",
        "campaign_id": "camp_101",
        "schema_version": 1
    }


def create_producer():
    """Create and return a Kafka producer."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )


def main():
    producer = create_producer()

    try:
        event = create_event()

        future = producer.send(KAFKA_TOPIC, value=event)
        metadata = future.get(timeout=10)

        print("Event successfully published!")
        print(f"Event: {event}")
        print(f"Topic: {metadata.topic}")
        print(f"Partition: {metadata.partition}")
        print(f"Offset: {metadata.offset}")

    except Exception as error:
        print(f"Failed to publish event: {error}")

    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
