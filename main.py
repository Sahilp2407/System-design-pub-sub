"""
main.py
--------
EventFlow ka DEMO. Ye chala kar pura system action mein dikhta hai:

  - 1 topic ('user-events') with 3 partitions
  - Group 'analytics'      : 2 consumers  -> LOAD BALANCING (partitions baant lete hain)
  - Group 'notifications'  : 1 consumer   -> FAN-OUT (saare messages milte hain)
                             + retry demo (fail_rate)
  - 1 producer 12 events publish karta hai (keys ke saath -> ordering)
  - Last mein DURABILITY proof: broker restart, DB se data wapas.

Chalane ke liye:  python main.py
"""

import logging
import time
import os

from broker import Broker
from producer import Producer
from consumer import Consumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)-8s | %(message)s",
    datefmt="%H:%M:%S",
)

DB = "eventflow.db"


def main():
    if os.path.exists(DB):
        os.remove(DB)                          # fresh start

    print("=" * 70)
    print(" EventFlow — Publish/Subscribe System Demo")
    print("=" * 70)

    broker = Broker(DB)
    broker.create_topic("user-events", num_partitions=3)

    # Group 1: analytics -> 2 consumers (load balanced)
    a1 = Consumer(broker, "user-events", "analytics", "A1")
    a2 = Consumer(broker, "user-events", "analytics", "A2")
    # Group 2: notifications -> 1 consumer (gets everything), with retry demo
    n1 = Consumer(broker, "user-events", "notifications", "N1", fail_rate=0.2)

    for c in (a1, a2, n1):
        c.start()

    # Producer publishes events
    producer = Producer(broker, "web-app")
    users = ["user_1", "user_2", "user_3", "user_4"]
    actions = ["login", "click", "purchase", "logout"]

    print("\n--- Producer is publishing 12 events ---\n")
    for i in range(12):
        producer.send(
            "user-events",
            {"action": actions[i % 4], "seq": i},
            key=users[i % len(users)],
        )
        time.sleep(0.05)

    time.sleep(4)                              # consumers ko process karne do

    for c in (a1, a2, n1):
        c.stop()

    # Summary
    print("\n" + "=" * 70)
    print(" SUMMARY")
    print("=" * 70)
    total = broker.storage.count_messages("user-events")
    print(f"Total messages stored (durable on disk) : {total}")
    print(f"analytics/A1 processed                  : {a1.processed}")
    print(f"analytics/A2 processed                  : {a2.processed}")
    print(f"  -> analytics group total              : {a1.processed + a2.processed}"
          f"   (load balanced, should = {total})")
    print(f"notifications/N1 processed              : {n1.processed}"
          f"   (fan-out, should = {total} even with retries)")

    # Durability proof
    print("\n--- Durability check: broker band, naya broker same DB se ---")
    broker.storage.close()
    broker2 = Broker(DB)
    print(f"Messages still present after restart    : "
          f"{broker2.storage.count_messages('user-events')}")
    broker2.storage.close()
    print("=" * 70)


if __name__ == "__main__":
    main()
