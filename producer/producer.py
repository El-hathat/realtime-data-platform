import json
import time
import uuid
import random
import os

from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

TOPIC = os.getenv("KAFKA_TOPIC", "video-events")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    retries=5
)

EVENT_TYPES = [
    "video_started",
    "video_paused",
    "video_completed",
    "video_liked"
]


def generate_event():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.randint(1, 1000),
        "video_id": random.randint(1, 100),
        "event_type": random.choice(EVENT_TYPES),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": random.randint(10, 3600)
    }


print("Starting Kafka event producer...")

try:
    while True:
        event = generate_event()

        producer.send(TOPIC, value=event)

        print(f"Event sent: {event}")

        time.sleep(2)

except KeyboardInterrupt:
    print("Producer stopping...")

finally:
    producer.flush()
    producer.close()