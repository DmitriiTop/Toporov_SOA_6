import json
from datetime import datetime, timezone

from confluent_kafka import Producer


producer = Producer({
    "bootstrap.servers": "kafka:9092",
    "acks": "all"
})


def send_to_dlq(event, error, message):
    data = {
        "original_event": event,
        "error_reason": str(error),
        "error_code": type(error).__name__,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {
            "partition": message.partition(),
            "offset": message.offset()
        }
    }

    errors = []

    def delivery_report(error, message):
        if error:
            errors.append(error)

    producer.produce(
        "warehouse-events-dlq",
        value=json.dumps(data).encode("utf-8"),
        on_delivery=delivery_report
    )

    if producer.flush(10) != 0 or errors:
        raise RuntimeError("DLQ delivery failed")

    print(f"Event sent to DLQ: {error}")