"""Checks that old messages are deleted while clients write, also when the broker is killed (kill -9) meanwhile.

Usage: python src/test/python/retention.py [rounds]   (after `mvn verify`)
"""

import random
import sys
import tempfile
import threading

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

KEPT_BYTES = 20_000
SEGMENT_BYTES = 3000
ARGUMENTS = [f"--segment.max.bytes={SEGMENT_BYTES}", f"--retention.bytes={KEPT_BYTES}",
             "--retention.check.interval.ms=5"]
VALUE = 100


def write_until_killed(broker, confirmed):
    """Every message contains its number, and numbers are never repeated."""
    producer = Producer({"bootstrap.servers": broker.address, "message.send.max.retries": 0, "linger.ms": 1,
                         "message.timeout.ms": 5000})

    def on_delivery(error, message):
        if error is None:
            confirmed[message.offset()] = message.value()

    threading.Timer(random.uniform(0.1, 0.5), broker.kill).start()
    number = confirmed["next"]
    while broker.process.poll() is None:
        producer.produce("t", str(number).encode().ljust(VALUE), partition=0, on_delivery=on_delivery)
        number += 1
        producer.poll(0 if number % 10 else 0.001)
    confirmed["next"] = number
    producer.purge()
    producer.flush(10)


def check(broker, confirmed, previous_start):
    consumer = Consumer({"bootstrap.servers": broker.address, "group.id": "unused", "enable.auto.commit": False,
                         "auto.offset.reset": "earliest"})
    partition = TopicPartition("t", 0, 0)  # offset 0 is gone, so the client has to find the new start
    start, end = consumer.get_watermark_offsets(partition, timeout=10)
    if start < previous_start:
        raise AssertionError(f"deleted messages came back: {start} after {previous_start}")
    confirmed_offsets = [offset for offset in confirmed if offset != "next"]
    if confirmed_offsets and max(confirmed_offsets) >= end:
        raise AssertionError(f"confirmed message {max(confirmed_offsets)} is missing, the end is {end}")
    kept = (end - start) * VALUE
    if start > 0 and kept < KEPT_BYTES / 2:  # the rest is what the batches need besides the values
        raise AssertionError(f"only {kept} bytes are left")
    consumer.assign([partition])
    offset = None
    while offset is None or offset < end - 1:
        message = consumer.poll(10)
        if message is None or message.error():
            raise AssertionError(f"cannot read after offset {offset} of {start}..{end}: {message and message.error()}")
        if offset is not None and message.offset() != offset + 1:
            raise AssertionError(f"offset {message.offset()} follows {offset}")
        offset = message.offset()
        if confirmed.get(offset, message.value()) != message.value():
            raise AssertionError(f"wrong message at offset {offset}")
    consumer.close()
    return start


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 15
    confirmed = {"next": 0}
    start = 0
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir, *ARGUMENTS) as broker:
            admin = AdminClient({"bootstrap.servers": broker.address})
            admin.create_topics([NewTopic("t", 1, 1)])["t"].result(10)
        for i in range(rounds):
            with Broker(data_dir, *ARGUMENTS) as broker:
                write_until_killed(broker, confirmed)
            with Broker(data_dir, *ARGUMENTS) as broker:
                start = check(broker, confirmed, start)
                if errors := [line for line in broker.log if "ERROR" in line or "SEVERE" in line]:
                    raise AssertionError(f"round {i}: the broker reported errors: {errors[:3]}")
    if start == 0:
        raise AssertionError("nothing was deleted")
    print(f"OK: {rounds} kills, {len(confirmed) - 1} confirmed messages, the first {start} were deleted")


if __name__ == "__main__":
    main()
