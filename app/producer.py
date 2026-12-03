import sys
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField


TOPIC = "warehouse-events"

registry = SchemaRegistryClient({
    "url": "http://schema-registry:8081"
})

schema = Path("schemas/warehouse_event.avsc").read_text()

serializer = AvroSerializer(registry, schema)

producer = Producer({
    "bootstrap.servers": "kafka:9092",
    "acks": "all"
})


def delivery_report(error, message):
    if error:
        raise RuntimeError(str(error))

    print(
        f"Sent: partition={message.partition()}, "
        f"offset={message.offset()}"
    )


event = json.loads(sys.argv[1])

event.setdefault("event_id", str(uuid.uuid4()))
event.setdefault(
    "timestamp",
    datetime.now(timezone.utc).isoformat()
)

value = serializer(
    event,
    SerializationContext(TOPIC, MessageField.VALUE)
)

producer.produce(
    topic=TOPIC,
    key=event["event_id"],
    value=value,
    on_delivery=delivery_report
)

if producer.flush(10) != 0:
    raise RuntimeError("Event delivery timeout")

print(json.dumps(event, ensure_ascii=False))