import os
import json

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

orders = [
    {
        "order_id": 1005,
        "user_id": 104,
        "item": "Pizza",
        "city": "Pune"
    },
    {
        "order_id": 1006,
        "user_id": 105,
        "item": "Burger",
        "city": "Mumbai"
    }
]

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered to {msg.topic()} "
            f"Partition: {msg.partition()} "
            f"Offset: {msg.offset()}"
        )


def main():

    config = {
        "bootstrap.servers": os.getenv("BOOTSTRAP_SERVERS"),
        "sasl.username": os.getenv("API_KEY"),
        "sasl.password": os.getenv("API_SECRET"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "acks": "all"
    }

    producer = Producer(config)

    topic = os.getenv("TOPIC_NAME")

    for order in orders:

        producer.produce(
            topic=topic,
            key=order["city"],
            value=json.dumps(order),
            callback=delivery_report
        )

    producer.flush()


if __name__ == "__main__":
    main()