"""
consumer.py
------------
Consumer = jo messages padhta hai. Har consumer ek alag THREAD mein chalta hai
(asynchronous delivery -> low latency).

Reliability: agar message process karte waqt fail ho jaye, to offset commit
NAHI karte -> wahi message agle poll mein dobara aata hai (at-least-once delivery).
"""

import threading
import time
import random
import logging

log = logging.getLogger("CONSUMER")


class Consumer:
    def __init__(self, broker, topic, group, consumer_id,
                 handler=None, fail_rate=0.0, poll_interval=0.3, event_sink=None):
        self.broker = broker
        self.topic = topic
        self.group = group
        self.consumer_id = consumer_id
        self.handler = handler or self._default_handler
        self.fail_rate = fail_rate            # processing failure simulate (retry demo)
        self.poll_interval = poll_interval
        self.processed = 0
        self._running = False
        self._thread = None
        self.event_sink = event_sink
        broker.join_group(topic, group, consumer_id)

    def _default_handler(self, row):
        log.info(f"[{self.group}/{self.consumer_id}] RECV part={row['partition']} "
                 f"offset={row['offset']} key={row['key']} value={row['value']}")

    def start(self):
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while self._running:
            # har cycle mein apne assigned partitions pucho (rebalance reflect ho jaye)
            for p in self.broker.get_assignment(self.topic, self.group, self.consumer_id):
                for row in self.broker.poll(self.topic, self.group, p):
                    # kabhi-kabhi processing fail -> retry (ordering preserve)
                    if random.random() < self.fail_rate:
                        log.warning(f"[{self.group}/{self.consumer_id}] FAIL "
                                    f"part={p} offset={row['offset']} -> retry next poll")
                        if self.event_sink:
                            self.event_sink("fail", self.group, self.consumer_id, p, row["offset"], row["key"], row["value"])
                        break                 # commit mat karo, aage mat badho
                    self.handler(row)
                    self.broker.commit(self.topic, self.group, p, row["offset"])
                    self.processed += 1
                    if self.event_sink:
                        self.event_sink("recv", self.group, self.consumer_id, p, row["offset"], row["key"], row["value"])
            time.sleep(self.poll_interval)

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=2)
