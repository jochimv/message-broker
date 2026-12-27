"""Checks that compacted topics keep the latest message of each key, also when the broker is killed (kill -9) meanwhile.

Usage: python src/test/python/compact.py [rounds]   (after `mvn verify`)
"""

import random
import sys
import tempfile
import threading

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

ARGUMENTS = ["--segment.max.bytes=5000", "--retention.check.interval.ms=5"]
KEYS = 20
# The topics are named after their compression. The broker cannot read the messages of the last one.
TOPICS = ["none", "gzip", "lz4", "snappy", "zstd"]


def write_until_killed(broker, numbers, confirmed):
    """The values of a key are growing numbers."""
    producers = {topic: Producer({"bootstrap.servers": broker.address, "compression.type": topic, "linger.ms": 1,
                                  "enable.idempotence": True, "message.timeout.ms": 5000}) for topic in TOPICS}

    def on_delivery(error, message):
        if error is None:
            confirmed[message.topic(), message.key()] = int(message.value())

    threading.Timer(random.uniform(0.3, 0.8), broker.kill).start()
    while broker.process.poll() is None:
        for topic, producer in producers.items():
            key = f"key {random.randrange(KEYS)}".encode()
            numbers[topic] += 1
            producer.produce(topic, str(numbers[topic]).encode(), key, partition=0, on_delivery=on_delivery)
            producer.poll(0 if numbers[topic] % 20 else 0.001)
    for producer in producers.values():
        producer.purge()
        producer.flush(10)


def check(broker, numbers, confirmed):
    """Returns how many messages are left in each topic."""
    left = {}
    consumer = Consumer({"bootstrap.servers": broker.address, "group.id": "unused", "enable.auto.commit": False,
                         "enable.partition.eof": True})
    for topic in TOPICS:
        consumer.assign([TopicPartition(topic, 0, 0)])
        values = {}
        left[topic] = 0
        while True:
            message = consumer.poll(10)
            if message is None:
                raise AssertionError(f"{topic}: no answer after {left[topic]} messages")
            if message.error():
                break  # the end
            left[topic] += 1
            value = int(message.value())
            if not values.get(message.key(), 0) < value <= numbers[topic]:
                raise AssertionError(f"{topic}: {message.key()} got {value} after {values.get(message.key())}")
            values[message.key()] = value
        for (confirmed_topic, key), value in confirmed.items():
            if confirmed_topic == topic and values.get(key, 0) < value:
                raise AssertionError(f"{topic}: {key} is {values.get(key)}, but {value} was confirmed")
    consumer.close()
    return left


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 15
    numbers = dict.fromkeys(TOPICS, 0)
    confirmed = {}
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir) as broker:
            admin = AdminClient({"bootstrap.servers": broker.address})
            for created in admin.create_topics([NewTopic(topic, 1, 1, config={"cleanup.policy": "compact"})
                                                for topic in TOPICS]).values():
                created.result(10)
        for _ in range(rounds):
            with Broker(data_dir, *ARGUMENTS) as broker:
                check(broker, numbers, confirmed)
                write_until_killed(broker, numbers, confirmed)
        with Broker(data_dir) as broker:
            left = check(broker, numbers, confirmed)
    for topic in TOPICS[:-1]:
        if left[topic] > numbers[topic] / 2:
            raise AssertionError(f"{topic}: {left[topic]} of {numbers[topic]} messages are left")
    print(f"OK: {rounds} kills, no key lost its latest value, "
          + ", ".join(f"{topic}: {left[topic]} of {numbers[topic]} messages left" for topic in TOPICS))


if __name__ == "__main__":
    main()
