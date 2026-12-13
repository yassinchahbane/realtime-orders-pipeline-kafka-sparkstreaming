import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from faker import Faker
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

fake = Faker()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders_events")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "2"))
LATE_EVENT_PROBABILITY = float(os.getenv("LATE_EVENT_PROBABILITY", "0.15"))

CATALOG = {
    "Electronics": [("Wireless Headphones", 79.99), ("Mechanical Keyboard", 129.99), ("4K Monitor", 349.99)],
    "Clothing": [("Running Jacket", 89.50), ("Cotton T-Shirt", 24.99), ("Sneakers", 110.00)],
    "Home & Kitchen": [("Coffee Maker", 95.00), ("Air Fryer", 119.99), ("Blender", 69.99)],
    "Books": [("Data Engineering Guide", 49.99), ("Distributed Systems", 54.50), ("Clean Code", 38.00)],
    "Sports": [("Yoga Mat", 29.99), ("Dumbbell Set", 85.00), ("Cycling Helmet", 65.00)],
}

PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "apple_pay"]


def ensure_topic_exists(bootstrap_servers: str, topic_name: str, num_partitions: int = 3) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        topic = NewTopic(name=topic_name, num_partitions=num_partitions, replication_factor=1)
        admin.create_topics(new_topics=[topic], validate_only=False)
        print(f"Topic '{topic_name}' créé avec {num_partitions} partitions.")
    except TopicAlreadyExistsError:
        print(f"Topic '{topic_name}' existe déjà.")
    finally:
        admin.close()


def generate_order_event() -> tuple[str, dict]:
    category = random.choice(list(CATALOG.keys()))
    product, unit_price = random.choice(CATALOG[category])
    quantity = random.randint(1, 4)
    now = datetime.now(timezone.utc)

    # Simuler un événement tardif (ex: perte de réseau mobile)
    is_late = random.random() < LATE_EVENT_PROBABILITY
    if is_late:
        event_time = now - timedelta(seconds=random.randint(30, 180))
    else:
        event_time = now

    event = {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"CUST-{random.randint(1000, 9999)}",
        "category": category,
        "product": product,
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": round(unit_price * quantity, 2),
        "payment_method": random.choice(PAYMENT_METHODS),
        "city": fake.city(),
        "event_time": event_time.isoformat(),
        "is_late_simulated": is_late,
    }
    return category, event


def main() -> None:
    ensure_topic_exists(BOOTSTRAP_SERVERS, TOPIC, num_partitions=3)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )

    print(f"Envoi des commandes vers '{TOPIC}' (~{EVENTS_PER_SECOND} events/sec)...")
    sleep_interval = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 1.0

    try:
        while True:
            key, event = generate_order_event()
            future = producer.send(TOPIC, key=key, value=event)
            meta = future.get(timeout=10)
            tag = "[LATE]" if event["is_late_simulated"] else "[LIVE]"
            print(
                f"{tag} partition={meta.partition} offset={meta.offset} "
                f"category={key} amount={event['total_amount']} event_time={event['event_time']}"
            )
            time.sleep(sleep_interval)
    except KeyboardInterrupt:
        print("Arrêt du producteur...")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()