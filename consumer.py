import json
import time
from kafka import KafkaConsumer


def create_consumer():
    # Retry logic to wait for Kafka to be ready
    retries = 0
    while retries < 10:
        try:
            return KafkaConsumer(
                "test1",
                bootstrap_servers=["localhost:9092"],
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="my-group",
                value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            )
        except Exception as e:
            print(f"Waiting for Kafka... ({e})")
            time.sleep(2)
            retries += 1
    raise Exception("Could not connect to Kafka")


consumer = create_consumer()

print("Consumer listening... Press Ctrl+C to stop.")
try:
    for message in consumer:
        print(f"Received: {message.value}")
except KeyboardInterrupt:
    print("Stopping...")
