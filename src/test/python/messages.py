"""Sends messages with a real producer and compares what a real consumer reads back, for every compression type.

Usage: python src/test/python/messages.py [compression type ...]   (after `mvn verify`)
"""

import pathlib
import struct
import sys
import tempfile
import time

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

PARTITIONS = 3
COMPRESSIONS = ["none", "gzip", "snappy", "lz4", "zstd"]
# This client only sends lz4 to brokers with consumer groups. Until this broker has them, it sends plain batches.
STORED_AS = {"lz4": "none"}
MESSAGE_COUNT = 100_000
SMALL_SEGMENTS = "--segment.max.bytes=200000"  # so that every check crosses several files


def create_topic(address, name, partitions=PARTITIONS):
    client = AdminClient({"bootstrap.servers": address})  # must outlive the request
    client.create_topics([NewTopic(name, partitions, 1)])[name].result(10)


def message(i):
    """Content that depends on i, including empty and null values."""
    key = None if i % 7 == 0 else f"key-{i}".encode()
    value = None if i % 11 == 0 else b"" if i % 13 == 0 else (f"value-{i}-" * (1 + i % 5)).encode()
    headers = None if i % 3 else [("number", str(i).encode()), ("empty", b""), ("null", None)]
    return key, value, headers


def send(address, topic, numbers, compression="none"):
    """Sends the messages and returns {partition: [(offset, number), ...]} as confirmed by the broker."""
    confirmed = {p: [] for p in range(PARTITIONS)}
    errors = []

    def on_delivery(number):
        def callback(error, delivered):
            if error:
                errors.append(error)
            else:
                confirmed[delivered.partition()].append((delivered.offset(), number))
        return callback

    producer = Producer({"bootstrap.servers": address, "compression.type": compression, "linger.ms": 5})
    for i in numbers:
        key, value, headers = message(i)
        while True:
            try:
                producer.produce(topic, value, key, partition=i % PARTITIONS, headers=headers,
                                 on_delivery=on_delivery(i))
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
    if producer.flush(60) or errors:
        raise AssertionError(f"not everything was confirmed: {errors[:3]}")
    return confirmed


def read(address, topic, starts, count, timeout=60):
    """Reads count messages from the given {partition: offset}, without a consumer group."""
    consumer = Consumer({"bootstrap.servers": address, "group.id": "unused", "enable.auto.commit": False,
                         "auto.offset.reset": "error"})
    consumer.assign([TopicPartition(topic, p, offset) for p, offset in starts.items()])
    received = {p: [] for p in starts}
    deadline = time.monotonic() + timeout
    try:
        while count > 0:
            if time.monotonic() > deadline:
                raise AssertionError(f"{count} messages are missing")
            for m in consumer.consume(min(count, 1000), 0.2):
                if m.error():
                    if m.error().code() == KafkaError._ALL_BROKERS_DOWN:
                        continue
                    raise AssertionError(m.error())
                received[m.partition()].append(m)
                count -= 1
    finally:
        consumer.close()
    return received


def check_content(confirmed, received):
    for partition, messages in received.items():
        expected = confirmed[partition]
        actual_offsets = [m.offset() for m in messages]
        if actual_offsets != [offset for offset, _ in expected]:
            raise AssertionError(f"partition {partition}: wrong offsets, starting {actual_offsets[:5]}")
        for m, (offset, number) in zip(messages, expected):
            if (m.key(), m.value(), m.headers()) != message(number):
                raise AssertionError(f"partition {partition}, offset {offset}: "
                                     f"{(m.key(), m.value(), m.headers())} != {message(number)}")


def check_stored_compression(data_dir, compression):
    """The broker must store what the client sent, so some batch has to be marked with this compression type."""
    types = set()
    for file in pathlib.Path(data_dir).glob(f"{compression}-*/*.log"):
        data = file.read_bytes()
        at = 0
        while at < len(data):
            types.add(struct.unpack_from(">h", data, at + 21)[0] & 7)
            at += struct.unpack_from(">i", data, at + 8)[0] + 12
    if COMPRESSIONS.index(STORED_AS.get(compression, compression)) not in types:
        raise AssertionError(f"{compression}: the stored batches have compression types {types}")


def main():
    count = MESSAGE_COUNT
    compressions = sys.argv[1:] or COMPRESSIONS
    with tempfile.TemporaryDirectory() as data_dir:
        confirmed = {}
        with Broker(data_dir, SMALL_SEGMENTS) as broker:
            for compression in compressions:
                started = time.monotonic()
                create_topic(broker.address, compression)
                confirmed[compression] = send(broker.address, compression, range(count), compression)
                for partition, entries in confirmed[compression].items():
                    # The offsets have no gaps, and the order is the order of sending.
                    numbers = list(range(partition, count, PARTITIONS))
                    if entries != list(enumerate(numbers)):
                        raise AssertionError(f"{compression}, partition {partition}: wrong confirmations")
                received = read(broker.address, compression, {p: 0 for p in range(PARTITIONS)}, count)
                check_content(confirmed[compression], received)
                check_stored_compression(data_dir, compression)
                print(f"{compression}: {count} messages in {time.monotonic() - started:.1f} s", flush=True)
        with Broker(data_dir, SMALL_SEGMENTS) as broker:
            # After a restart, from the middle of each partition
            for compression in compressions:
                tail = {p: entries[len(entries) // 2:] for p, entries in confirmed[compression].items()}
                starts = {p: entries[0][0] for p, entries in tail.items()}
                received = read(broker.address, compression, starts, sum(map(len, tail.values())))
                check_content(tail, received)
    names = [f"{c}, stored as {STORED_AS[c]}" if c in STORED_AS else c for c in compressions]
    print(f"OK: {count} messages came back unchanged, also after a restart ({', '.join(names)})")


if __name__ == "__main__":
    main()
