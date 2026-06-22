"""
producer.py
------------
Producer = jo messages bhejta hai. Bahut simple: ek Message banao aur
broker ko publish karne ke liye de do.
"""

from message import Message


class Producer:
    def __init__(self, broker, name="producer"):
        self.broker = broker
        self.name = name

    def send(self, topic, value, key=None):
        """topic pe ek event publish karo. key do agar ordering chahiye."""
        msg = Message(topic=topic, value=value, key=key)
        return self.broker.publish(msg)
