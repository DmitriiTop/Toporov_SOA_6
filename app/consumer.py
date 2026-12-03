import base64

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

from events import process_event
from dlq import send_to_dlq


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

        try:
            event = deserializer(
                message.value(),
                SerializationContext(
                    message.topic(),
                    MessageField.VALUE
                )
            )

        except Exception as error:
            original = {
                "raw_base64": base64.b64encode(
                    message.value() or b""
                ).decode("ascii")
            }

            send_to_dlq(original, error, message)

            consumer.commit(
                message=message,
                asynchronous=False
            )

            continue

        try:
            process_event(event)

        except (ValueError, KeyError, TypeError) as error:
            send_to_dlq(event, error, message)

        consumer.commit(
            message=message,
            asynchronous=False
        )

        print(
            f"Handled event_id={event.get('event_id')}, "
            f"event_type={event.get('event_type')}, "
            f"offset={message.offset()}, "
            f"partition={message.partition()}"
        )

finally:
    consumer.close()