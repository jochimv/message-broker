"""Checks with a real client that messages can be found by time, also after a restart.

Usage: python src/test/python/times.py   (after `mvn verify`)
"""

import tempfile

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

MESSAGES = 5000
START = 1_700_000_000_000


def produce(address):
    admin = AdminClient({"bootstrap.servers": address})
    admin.create_topics([NewTopic("t", 1, 1)])["t"].result()
    producer = Producer({"bootstrap.servers": address, "enable.idempotence": True, "batch.num.messages": 50})
    for i in range(MESSAGES):
        producer.produce("t", str(i).encode(), timestamp=START + i * 10)
    if producer.flush(30) != 0:
        raise AssertionError("not all messages were confirmed")


def check_times(address):
    consumer = Consumer({"bootstrap.servers": address, "group.id": "unused", "enable.auto.commit": False})
    for wanted in (0, 1, 777, 2500, MESSAGES - 1):
        found = consumer.offsets_for_times([TopicPartition("t", 0, START + wanted * 10)], timeout=10)[0]
        # The answer is the start of a batch, which has at most 50 messages.
        if found.error or not wanted - 50 < found.offset <= wanted:
            raise AssertionError(f"looked for message {wanted}, got {found}")
    late = consumer.offsets_for_times([TopicPartition("t", 0, START + MESSAGES * 10)], timeout=10)[0]
    if late.error or late.offset != -1:  # the end of the partition
        raise AssertionError(f"found a message from the future: {late}")
    consumer.close()


def main():
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir, "--segment.max.bytes=50000") as broker:
            produce(broker.address)
            check_times(broker.address)
        with Broker(data_dir, "--segment.max.bytes=50000") as broker:
            check_times(broker.address)
    print("OK: messages are found by time, also after a restart")


if __name__ == "__main__":
    main()
