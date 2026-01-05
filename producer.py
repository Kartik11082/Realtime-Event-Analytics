import time
import json
from kafka import KafkaProducer


def create_producer():
    # Retry logic to wait for Kafka to be ready
    retries = 0
    while retries < 10:
        try:
            return KafkaProducer(
                bootstrap_servers=["localhost:9092"],
                value_serializer=lambda x: json.dumps(x).encode("utf-8"),
            )
        except Exception as e:
            print(f"Waiting for Kafka... ({e})")
            time.sleep(2)
            retries += 1
    raise Exception("Could not connect to Kafka")


producer = create_producer()

print("Producer started. Press Ctrl+C to stop.")
try:
    i = 0
    while True:
        data = input("Enter data: ")
        producer.send("test1", value=data)
        print(f"Sent: {data}")
        i += 1
        time.sleep(1)
except KeyboardInterrupt:
    print("Stopping...")
finally:
    producer.close()
