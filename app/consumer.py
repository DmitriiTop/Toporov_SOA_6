from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

from events import process_event


TOPIC = "warehouse-events"

consumer = Consumer({
    "bootstrap.servers": "kafka:9092",
    "group.id": "warehouse-state-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

registry = SchemaRegistryClient({
    "url": "http://schema-registry:8081"
})

deserializer = AvroDeserializer(registry)

consumer.subscribe([TOPIC])

print("Consumer started")

try:
    while True:

        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            print(message.error())
            continue

        event = deserializer(
            message.value(),
            SerializationContext(
                message.topic(),
                MessageField.VALUE
            )
        )

        process_event(event)

        consumer.commit(
            message=message,
            asynchronous=False
        )

        print(
            f"Processed event_id={event['event_id']}, "
            f"event_type={event['event_type']}, "
            f"offset={message.offset()}, "
            f"partition={message.partition()}"
        )

finally:
    consumer.close()