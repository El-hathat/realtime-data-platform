import json
import os
import time

import psycopg2

from kafka import KafkaConsumer

KAFKA_SERVER = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_NAME = os.getenv("DB_NAME", "analytics")
DB_USER = os.getenv("DB_USER", "admin")
DB_PASSWORD = os.getenv("DB_PASSWORD", "admin123")


def connect_database():
    while True:
        try:
            connection = psycopg2.connect(
                host=DB_HOST,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD
            )

            print("Connected to PostgreSQL")
            return connection

        except psycopg2.OperationalError:
            print("Database unavailable. Retrying...")
            time.sleep(5)


connection = connect_database()
cursor = connection.cursor()

consumer = KafkaConsumer(
    "video-events",
    bootstrap_servers=KAFKA_SERVER,
    group_id="video-analytics-group",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print("Kafka consumer started...")

try:
    for message in consumer:

        event = message.value

        try:
            cursor.execute(
                """
                INSERT INTO video_events (
                    event_id,
                    user_id,
                    video_id,
                    event_type,
                    event_timestamp,
                    duration_seconds
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    event["event_id"],
                    event["user_id"],
                    event["video_id"],
                    event["event_type"],
                    event["timestamp"],
                    event["duration_seconds"]
                )
            )

            connection.commit()

            consumer.commit()

            print(f"Event processed: {event['event_id']}")

        except Exception as error:
            connection.rollback()
            print(f"Processing error: {error}")
            raise

except KeyboardInterrupt:
    print("Consumer stopping...")

finally:
    cursor.close()
    connection.close()
    consumer.close()