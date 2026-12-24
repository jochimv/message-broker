"""Checks with a real client that messages can be found by time, also after a restart.

Usage: python src/test/python/times.py   (after `mvn verify`)
"""

import tempfile

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

MESSAGES = 5000
START = 1_700_000_000_000
# The topics are named after their compression. The value tells whether the broker finds the exact message.
TOPICS = {"none": True, "gzip": True, "lz4": False, "zstd": False, "snappy": False}


def produce(address, topic, compression):
    admin = AdminClient({"bootstrap.servers": address})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result()
    producer = Producer({"bootstrap.servers": address, "enable.idempotence": True, "batch.num.messages": 50,
                         "compression.type": compression})
    for i in range(MESSAGES):
        producer.produce(topic, str(i).encode(), timestamp=START + i * 10)
    if producer.flush(30) != 0:
        raise AssertionError("not all messages were confirmed")


def check_times(address, topic, exact):
    consumer = Consumer({"bootstrap.servers": address, "group.id": "unused", "enable.auto.commit": False})
    for wanted in (0, 1, 777, 2500, MESSAGES - 1):
        found = consumer.offsets_for_times([TopicPartition(topic, 0, START + wanted * 10 - 5)], timeout=10)[0]
        # Otherwise the answer is the start of a batch, which has at most 50 messages.
        earliest = wanted if exact else max(0, wanted - 49)
        if found.error or not earliest <= found.offset <= wanted:
            raise AssertionError(f"looked for message {wanted}, got {found}")
    late = consumer.offsets_for_times([TopicPartition(topic, 0, START + MESSAGES * 10)], timeout=10)[0]
    if late.error or late.offset != -1:  # the end of the partition
        raise AssertionError(f"found a message from the future: {late}")
    consumer.close()


def main():
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir, "--segment.max.bytes=50000") as broker:
            for topic, exact in TOPICS.items():
                produce(broker.address, topic, topic)
                check_times(broker.address, topic, exact)
        with Broker(data_dir, "--segment.max.bytes=50000") as broker:
            for topic, exact in TOPICS.items():
                check_times(broker.address, topic, exact)
    print("OK: messages are found by time, also after a restart")


if __name__ == "__main__":
    main()
