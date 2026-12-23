"""Checks that a client can delete old messages, also when the broker is killed (kill -9) right afterwards.

Usage: python src/test/python/delete_messages.py [rounds]   (after `mvn verify`)
"""

import random
import sys
import tempfile

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

ARGUMENTS = ["--segment.max.bytes=5000"]


def send(address, numbers):
    producer = Producer({"bootstrap.servers": address, "linger.ms": 5, "batch.num.messages": 40})
    for number in numbers:
        producer.produce("t", str(number).encode(), partition=0)
    if producer.flush(10):
        raise AssertionError("not everything was confirmed")


def check(address, start, end):
    """Every message contains its offset. All before the start are gone, and the others are still there."""
    consumer = Consumer({"bootstrap.servers": address, "group.id": "unused", "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    limits = consumer.get_watermark_offsets(TopicPartition("t", 0), timeout=10)
    if limits != (start, end):
        raise AssertionError(f"expected offsets {(start, end)}, got {limits}")
    consumer.assign([TopicPartition("t", 0, max(0, start - 5))])  # deleted offsets lead to the start
    for expected in range(max(0, start - 5) if start == 0 else start, end):
        message = consumer.poll(10)
        if message is None or message.error() or (message.offset(), int(message.value())) != (expected, expected):
            raise AssertionError(f"expected message {expected}, got {message and (message.error(), message.value())}")
    consumer.close()


def delete_before(admin, offset):
    partition = TopicPartition("t", 0, offset)
    return admin.delete_records([partition], request_timeout=10)[partition].result().low_watermark


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 15
    start = end = 0
    with tempfile.TemporaryDirectory() as data_dir:
        for i in range(rounds):
            with Broker(data_dir, *ARGUMENTS) as broker:
                admin = AdminClient({"bootstrap.servers": broker.address})
                if i == 0:
                    admin.create_topics([NewTopic("t", 1, 1)])["t"].result(10)
                check(broker.address, start, end)
                count = random.randint(1, 1000)
                send(broker.address, range(end, end + count))
                end += count
                try:
                    delete_before(admin, end + 1)
                    raise AssertionError("messages that do not exist yet were deleted")
                except KafkaException:
                    pass
                new_start = random.randint(start, end)
                if delete_before(admin, new_start) != new_start:
                    raise AssertionError("the answer has the wrong start")
                start = new_start
                if i % 2:
                    check(broker.address, start, end)
        with Broker(data_dir, *ARGUMENTS) as broker:
            check(broker.address, start, end)
            if delete_before(AdminClient({"bootstrap.servers": broker.address}), -1) != end:
                raise AssertionError("not everything was deleted")
            check(broker.address, end, end)
            if problems := [line for line in broker.log if "ERROR" in line or "SEVERE" in line]:
                raise AssertionError(f"the broker reported errors: {problems[:3]}")
    print(f"OK: {rounds} kills, {end} messages, all were deleted in the end and none too early")


if __name__ == "__main__":
    main()
