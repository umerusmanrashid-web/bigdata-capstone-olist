"""Kafka producer – replays Olist delivered orders as a stream of JSON events.

Each event describes one delivered order (no customer identifiers are sent: data minimisation).
Key = customer_state, so all events from one state go to the same partition and keep their order.

Usage (from the repository root, with `docker compose up -d kafka kafdrop` running):
    python task3_pipeline/kafka/producer.py --limit 2000 --rate 200
"""
import argparse
import json
import os
import time
import uuid
from collections import Counter
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

TOPIC = "olist-order-events"
DATA_DIR = Path(os.getenv("OLIST_DATA_DIR", Path(__file__).resolve().parents[2] / "data" / "olist"))


def ensure_topic(bootstrap: str, partitions: int = 3) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap, "broker.address.family": "v4"})
    if TOPIC in admin.list_topics(timeout=10).topics:
        return
    futures = admin.create_topics([NewTopic(TOPIC, num_partitions=partitions, replication_factor=1)])
    futures[TOPIC].result()
    print(f"Created topic '{TOPIC}' with {partitions} partitions")


def load_events(limit: int) -> pd.DataFrame:
    ts = ["order_purchase_timestamp", "order_delivered_customer_date", "order_estimated_delivery_date"]
    orders = pd.read_csv(DATA_DIR / "olist_orders_dataset.csv", parse_dates=ts)
    customers = pd.read_csv(DATA_DIR / "olist_customers_dataset.csv",
                            usecols=["customer_id", "customer_state"], dtype=str)
    items = (pd.read_csv(DATA_DIR / "olist_order_items_dataset.csv", usecols=["order_id", "price", "freight_value"])
             .groupby("order_id", as_index=False).sum())
    events = (orders[(orders["order_status"] == "delivered") & orders[ts].notna().all(axis=1)]
              .merge(customers, on="customer_id").merge(items, on="order_id")
              .sort_values("order_delivered_customer_date"))          # replay in delivery-time order
    return events.tail(limit)                                          # most recent deliveries


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--limit", type=int, default=2000, help="number of events to send")
    parser.add_argument("--rate", type=float, default=200, help="events per second (0 = as fast as possible)")
    parser.add_argument("--create-topic-only", action="store_true", help="create the topic and exit")
    args = parser.parse_args()

    ensure_topic(args.bootstrap)
    if args.create_topic_only:
        print(f"Topic '{TOPIC}' is ready")
        return
    producer = Producer({"bootstrap.servers": args.bootstrap, "broker.address.family": "v4", "acks": "all",
                         "enable.idempotence": True, "linger.ms": 20, "client.id": "olist-producer"})
    acked, failed = Counter(), 0

    def on_delivery(err, msg):
        nonlocal failed
        if err is not None:
            failed += 1
        else:
            acked[msg.partition()] += 1

    events = load_events(args.limit)
    start = time.time()
    for i, row in enumerate(events.itertuples(index=False), start=1):
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "order_delivered",
            "order_id": row.order_id,
            "customer_state": row.customer_state,
            "purchase_ts": row.order_purchase_timestamp.isoformat(),
            "delivered_ts": row.order_delivered_customer_date.isoformat(),
            "estimated_delivery_date": row.order_estimated_delivery_date.date().isoformat(),
            "order_value": round(float(row.price + row.freight_value), 2),
            "sent_at": time.time(),
        }
        producer.produce(TOPIC, key=row.customer_state, value=json.dumps(event), on_delivery=on_delivery)
        producer.poll(0)
        if i <= 3:
            print("sent:", json.dumps(event))
        if args.rate:
            time.sleep(1 / args.rate)
    producer.flush(30)

    elapsed = time.time() - start
    print(f"\nProduced {sum(acked.values())} events to '{TOPIC}' in {elapsed:.1f}s "
          f"({sum(acked.values()) / elapsed:.0f} events/s); failed: {failed}")
    print("Acknowledged per partition:", dict(sorted(acked.items())))


if __name__ == "__main__":
    main()
