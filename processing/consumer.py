"""Consume events from Kafka and coordinate processing."""



import json

from kafka import KafkaConsumer


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "ad-events-raw"
CONSUMER_GROUP = "adpulse-python-consumer"


def create_consumer():
    """Create and return a Kafka consumer."""

    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(value.decode("utf-8"))
    )


def main():
    consumer = create_consumer()

    print("Python Kafka consumer started...")
    print(f"Listening to topic: {KAFKA_TOPIC}")

    try:
        for message in consumer:
            event = message.value

            print("\nEvent received!")
            print(f"Event ID: {event.get('event_id')}")
            print(f"Event Type: {event.get('event_type')}")
            print(f"Campaign ID: {event.get('campaign_id')}")
            print(f"Partition: {message.partition}")
            print(f"Offset: {message.offset}")
            print("-" * 40)

    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
