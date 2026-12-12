"""
=============================================================
  KAFKA PRODUCER — Simulator E-commerce
=============================================================
    It generates and publishes fake events on topics
        - orders: new purchase orders
        - users: updates user profiles
        - inventory: stock variation products

    To launch:
        source venv/bin/activate
        python -m pip install -r requirements.txt
        python producer.py
            
    Parameters: 
        --rate     messages/s per topic (default: 1)
        --duration total seconds (default: 60, 0 = infinite)

=============================================================
"""

import argparse 
import json 
import random 
import time 
import uuid 
from datetime import datetime, timezone

from confluent_kafka import Producer
from faker import Faker

KAFKA_BOOTSTRAP = "localhost:9092" # exposed door from docker-compose

CATEGORIES = ["Electronics", "Clothing", "Books", "Home & Garden", "Sports", "Toys", "Food", "Beauty"]
STATUSES   = ["pending", "confirmed", "shipped", "delivered", "cancelled"]
PAYMENT    = ["credit_card", "paypal", "bank_transfer", "crypto"]

fake = Faker()
Faker.seed(42)
random.seed(42)

USER_IDS    = [str(uuid.uuid4()) for _ in range(50)]
PRODUCT_IDS = [str(uuid.uuid4()) for _ in range(200)]


def make_order() -> dict:
    items_count = random.randint(1, 5)
    items = [
        {
            "product_id": random.choice(PRODUCT_IDS),
            "product_name": fake.word().capitalize() + " " + fake.word(),
            "category": random.choice(CATEGORIES),
            "quantity": random.randint(1, 3),
            "unit_price": round( random.uniform(5.0, 999.0), 2)
        }
        for _ in range(items_count)
    ]
    total = round(sum(i["quantity"] * i["unit_price"] for i in items), 2)

    return {
        "event_type": "order_created",
        "order_id": str(uuid.uuid4()),
        "user_id": random.choice(USER_IDS),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "status": random.choices(
            STATUSES,
            weights=[40, 30, 15, 10, 5],  # pending is the most common
        )[0],
        "items": items,
        "total_amount": total,
        "currency": "EUR",
        "payment_method": random.choice(PAYMENT),
        "shipping_address": {
            "street": fake.street_address(),
            "city": fake.city(),
            "zip": fake.postcode(),
            "country": "EU",
        },
        "discount_pct": random.choices([0, 5, 10, 20], weights=[60, 20, 15, 5])[0],
    }

def make_user() -> dict:
    return {
        "event_type": "user_updated",
        "user_id": random.choice(USER_IDS),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "email": fake.email(),
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "phone": fake.phone_number(),
        "birth_date": fake.date_of_birth(minimum_age=18, maximum_age=75).isoformat(),
        "city": fake.city(),
        "registration_date": fake.date_between(start_date="-3y", end_date="today").isoformat(),
        "loyalty_tier": random.choices(
            ["bronze", "silver", "gold", "platinum"],
            weights=[50, 30, 15, 5],
        )[0],
        "newsletter_opt_in": random.choice([True, False]),
        "total_orders": random.randint(0, 150),
        "total_spent": round(random.uniform(0, 10000), 2),
    }


def make_inventory() -> dict:
    product_id = random.choice(PRODUCT_IDS)
    change = random.randint(-10, 50)  # negative = purchase/return, positive = refurnish
    return {
        "event_type": "inventory_updated",
        "product_id": product_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "warehouse_id": f"WH-{random.randint(1, 5):02d}",
        "sku": f"SKU-{product_id[:8].upper()}",
        "category": random.choice(CATEGORIES),
        "quantity_change": change,
        "change_reason": (
            "sale" if change < 0
            else random.choice(["restock", "return", "manual_adjustment"])
        ),
        "current_stock": random.randint(0, 500),
        "reorder_threshold": random.randint(10, 50),
        "unit_cost": round(random.uniform(1.0, 500.0), 2),
        "supplier_id": f"SUP-{random.randint(1, 20):03d}",
    }


EVENT_GENERATORS = {
    "orders": make_order, 
    "users": make_user,
    "inventory": make_inventory 
}


delivered_count = {"total": 0, "errors": 0}


def delivery_report(err, msg) -> None:
    if err is not None:
        delivered_count["errors"] += 1
        print(f"  ✗ Delivery Error on {msg.topic()}: {err}")
    else: 
        delivered_count["total"] += 1 
        if delivered_count["total"] % 50 == 0:
            print(
                f"  ✓ {delivered_count['total']} messages delivered"
                f"(errors: {delivered_count["errors"]})"
            )



def run_producer(rate: float = 1.0, duration: int = 60):
    """
    Args: 
        rate: events per second per topic
        duration: seconds of execution (0 = illimited)
    """
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "ecommerce-simulator",
        # Batch settings for better throughput
        "linger.ms": 50,
        "batch.size": 32768,
        # Automatic retry
        "retries": 3,
        "acks": "all",
    })

    interval = 1.0 / rate 
    start_ts = time.time()
    cycle = 0

    print("=" * 60)
    print("  ECOMMERCE KAFKA PRODUCER")
    print(f"  Bootstrap:  {KAFKA_BOOTSTRAP}")
    print(f"  Rate:       {rate} msg/sec per topic ({3*rate} total msg/sec)")
    print(f"  Durata:     {'∞' if duration == 0 else f'{duration}s'}")
    print("=" * 60)
    print()

    try: 
        while True:
            cycle += 1
            elapsed = time.time() - start_ts 

            if duration > 0 and elapsed >= duration: 
                break 

            loop_start = time.time()

            for topic, generator in EVENT_GENERATORS.items():
                event = generator()
                key = event.get("order_id") or event.get("user_id") or event.get("product_id")

                producer.produce(
                    topic=topic,
                    key=key.encode("utf-8"),
                    value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
                    callback=delivery_report,
                )

            # Asynchronous flush every 10 cycles
            if cycle % 10 == 0:
                producer.poll(0)

            # Periodic status
            if cycle % 20 == 0: 
                print(
                    f"  [{elapsed:6.1f}s] Cicle {cycle} — "
                    f"delivered: {delivered_count['total']} | "
                    f"errors: {delivered_count['errors']}"
                )

            sleep_time = interval - (time.time() - loop_start)
            if sleep_time > 0: 
                time.sleep(sleep_time)

    except KeyboardInterrupt:
        print("\n  Manual Interruption (Ctrl+C)")
    
    finally:
        print("\n  Final flush in progress...")
        producer.flush(timeout=10)
        print(f"\n  Completed: {delivered_count["total"]} total messages delivered")
        print(f"  Errors: {delivered_count['errors']}")



if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka producer e-commerce simulator")
    parser.add_argument(
        "--rate",
        type=float,
        default=1.0,
        help="Messages/s per topic (default: 1.0)",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=60,
        help="Duration in seconds (0 = infinite, default: 60)",
    )
    args = parser.parse_args()

    run_producer(rate=args.rate, duration=args.duration)