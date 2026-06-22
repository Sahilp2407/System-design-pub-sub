"""
broker.py
----------
Broker = pub-sub system ka DIL.

Kaam:
  1. Topics create/manage karna
  2. Producer se message lekar sahi PARTITION mein route karna
  3. Message ko durable storage mein save karna
  4. Consumer groups ko partitions assign karna (load balancing)
  5. Consumers ko unke offset ke hisaab se messages dena (poll)
"""

import threading
import logging
from storage import Storage

log = logging.getLogger("BROKER")


def stable_hash(s: str) -> int:
    """Deterministic hash -> same key hamesha same partition pe jaye (ordering)."""
    h = 0
    for ch in s:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h


class Broker:
    def __init__(self, db_path="eventflow.db"):
        self.storage = Storage(db_path)
        self._rr = {}                 # round-robin counter (jab message ka key na ho)
        self._groups = {}             # (topic, group) -> [consumer_id, ...]
        self._lock = threading.Lock()

    # ---------------- TOPIC ----------------
    def create_topic(self, name, num_partitions=1):
        self.storage.create_topic(name, num_partitions)
        self._rr[name] = 0
        log.info(f"Topic create: '{name}' ({num_partitions} partitions)")

    # ---------------- PUBLISH ----------------
    def _pick_partition(self, topic, key):
        n = self.storage.get_num_partitions(topic)
        if key is not None:
            return stable_hash(key) % n          # key-based -> ordering guaranteed
        with self._lock:                         # no key -> round robin (spread load)
            p = self._rr.get(topic, 0) % n
            self._rr[topic] = p + 1
            return p

    def publish(self, message):
        if self.storage.get_num_partitions(message.topic) is None:
            raise ValueError(f"Topic '{message.topic}' exist nahi karta")
        message.partition = self._pick_partition(message.topic, message.key)
        message.offset = self.storage.append(
            message.topic, message.partition, message.message_id,
            message.key, message.value, message.timestamp,
        )
        log.info(f"PUBLISH  | part={message.partition} offset={message.offset} "
                 f"key={message.key} id={message.message_id}")
        return message

    # ---------------- CONSUMER GROUPS ----------------
    def join_group(self, topic, group, consumer_id):
        with self._lock:
            members = self._groups.setdefault((topic, group), [])
            if consumer_id not in members:
                members.append(consumer_id)
        log.info(f"JOIN     | consumer '{consumer_id}' -> group '{group}'")

    def get_assignment(self, topic, group, consumer_id):
        """Partitions ko group ke consumers mein baant do (har partition -> 1 consumer)."""
        with self._lock:
            members = sorted(self._groups.get((topic, group), []))
        if consumer_id not in members:
            return []
        n = self.storage.get_num_partitions(topic)
        idx = members.index(consumer_id)
        return [p for p in range(n) if p % len(members) == idx]

    # ---------------- POLL / COMMIT ----------------
    def poll(self, topic, group, partition, max_messages=5):
        committed = self.storage.get_committed_offset(topic, group, partition)
        return self.storage.read(topic, partition, committed, max_messages)

    def commit(self, topic, group, partition, offset):
        self.storage.commit_offset(topic, group, partition, offset)
