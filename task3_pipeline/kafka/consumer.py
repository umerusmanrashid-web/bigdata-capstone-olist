"""Kafka consumer – monitors delivery events in near real time.

Processing per event:
  * FILTER : keep only late deliveries (delivered after the promised date) and print an alert;
  * COUNT  : maintain running totals per customer state (events, late events, late rate).
Stops after --idle seconds without new messages and writes a JSON summary.

Usage:  python task3_pipeline/kafka/consumer.py --group delivery-monitor --idle 15
"""
import argparse
import json
import os
import time
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

from confluent_kafka import Consumer, KafkaError

TOPIC = "olist-order-events"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--group", default="delivery-monitor")
    parser.add_argument("--idle", type=float, default=15, help="stop after N seconds without messages")
    parser.add_argument("--summary", default="task3_pipeline/evidence/kafka_consumer_summary.json")
    args = parser.parse_args()

    consumer = Consumer({"bootstrap.servers": args.bootstrap, "broker.address.family": "v4", "group.id": args.group,
                         "auto.offset.reset": "earliest", "enable.auto.commit": True})
    consumer.subscribe([TOPIC])

    per_state = defaultdict(lambda: {"events": 0, "late": 0, "late_days_total": 0})
    total = late_total = alerts_shown = 0
    partitions_seen = defaultdict(int)
    latencies = []
    last_msg = time.time()

    print(f"Consuming '{TOPIC}' as group '{args.group}' ... (Ctrl+C to stop)")
    try:
        while time.time() - last_msg < args.idle:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print("Kafka error:", msg.error())
                continue
            last_msg = time.time()
            event = json.loads(msg.value())
            partitions_seen[msg.partition()] += 1
            latencies.append(time.time() - event.get("sent_at", time.time()))

            delivered = datetime.fromisoformat(event["delivered_ts"]).date()
            promised = date.fromisoformat(event["estimated_delivery_date"])
            days_late = (delivered - promised).days
            state = per_state[event["customer_state"]]
            state["events"] += 1
            total += 1

            if days_late > 0:                                   # FILTER: late deliveries only
                state["late"] += 1
                state["late_days_total"] += days_late
                late_total += 1
                if alerts_shown < 10:
                    print(f"  LATE  order={event['order_id'][:8]}… state={event['customer_state']} "
                          f"{days_late} day(s) late (partition {msg.partition()}, offset {msg.offset()})")
                    alerts_shown += 1
            if total % 500 == 0:                                # running COUNT
                print(f"  ...processed {total} events, {late_total} late ({late_total / total:.1%})")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

    if total == 0:
        print("No events received – is the producer running and the topic name correct?")
        return

    rows = sorted(((s, v["events"], v["late"], v["late"] / v["events"],
                    (v["late_days_total"] / v["late"]) if v["late"] else 0.0) for s, v in per_state.items()),
                  key=lambda r: (-r[2], -r[1]))
    print(f"\nProcessed {total} events from partitions {dict(sorted(partitions_seen.items()))}")
    print(f"Late deliveries: {late_total} ({late_total / total:.1%})")
    print(f"Median end-to-end latency (producer send -> consumer): {sorted(latencies)[len(latencies)//2]*1000:.0f} ms")
    print(f"\n{'state':<6}{'events':>8}{'late':>6}{'late %':>8}{'avg days late':>15}")
    for s, n, l, rate, avg_days in rows[:10]:
        print(f"{s:<6}{n:>8}{l:>6}{rate:>8.1%}{avg_days:>15.1f}")

    summary = {"topic": TOPIC, "group": args.group, "events": total, "late_events": late_total,
               "late_rate": round(late_total / total, 4), "partitions": dict(partitions_seen),
               "by_state": {s: {"events": n, "late": l, "late_rate": round(rate, 4)} for s, n, l, rate, _ in rows}}
    Path(args.summary).parent.mkdir(parents=True, exist_ok=True)
    Path(args.summary).write_text(json.dumps(summary, indent=2))
    print(f"\nSummary written to {args.summary}")


if __name__ == "__main__":
    main()
