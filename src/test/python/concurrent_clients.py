"""Two producers and three readers at the same time, and how the broker treats readers with special offsets.

Usage: python src/test/python/concurrent_clients.py   (after `mvn verify`)
"""

import concurrent.futures
import tempfile
import time

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from broker_process import Broker
from messages import PARTITIONS, check_content, create_topic, read, send

MESSAGES_PER_PRODUCER = 50_000


def check_simultaneous_clients(address):
    create_topic(address, "busy")
    total = 2 * MESSAGES_PER_PRODUCER
    with concurrent.futures.ThreadPoolExecutor() as pool:
        readers = [pool.submit(read, address, "busy", {p: 0 for p in range(PARTITIONS)}, total) for _ in range(3)]
        producers = [pool.submit(send, address, "busy", range(i * MESSAGES_PER_PRODUCER,
                                                              (i + 1) * MESSAGES_PER_PRODUCER)) for i in range(2)]
        confirmed = {p: [] for p in range(PARTITIONS)}
        for producer in producers:
            for partition, entries in producer.result().items():
                numbers = [number for _, number in sorted(entries)]
                if numbers != sorted(numbers):
                    raise AssertionError("the messages of one producer changed their order")
                confirmed[partition] += entries
        for partition, entries in confirmed.items():
            entries.sort()
            if [offset for offset, _ in entries] != list(range(len(entries))):
                raise AssertionError(f"partition {partition}: offsets are missing or used twice")
        for reader in readers:
            check_content(confirmed, reader.result())


def check_waiting_reader_gets_new_messages_quickly(address):
    create_topic(address, "quiet", 1)
    consumer = Consumer({"bootstrap.servers": address, "group.id": "unused", "enable.auto.commit": False,
                         "fetch.wait.max.ms": 10_000, "session.timeout.ms": 60_000, "socket.timeout.ms": 60_000})
    consumer.assign([TopicPartition("quiet", 0, 0)])
    consumer.poll(2)  # the broker now holds a request that would wait 10 seconds
    started = time.monotonic()
    producer = Producer({"bootstrap.servers": address})
    producer.produce("quiet", b"x")
    producer.flush(10)
    message = consumer.poll(8)
    waited = time.monotonic() - started
    consumer.close()
    if message is None or message.error() or waited > 5:
        raise AssertionError(f"got {message} after {waited:.1f} s")


def check_offsets(address):
    create_topic(address, "small", 1)
    producer = Producer({"bootstrap.servers": address})
    for i in range(5):
        producer.produce("small", str(i).encode())
    producer.flush(10)

    consumer = Consumer({"bootstrap.servers": address, "group.id": "unused", "enable.auto.commit": False,
                         "auto.offset.reset": "error"})
    if consumer.get_watermark_offsets(TopicPartition("small", 0), timeout=10) != (0, 5):
        raise AssertionError("wrong start or end offset")
    consumer.assign([TopicPartition("small", 0, 6)])
    deadline = time.monotonic() + 10
    codes = set()
    while KafkaError._AUTO_OFFSET_RESET not in codes:
        if time.monotonic() > deadline:
            raise AssertionError(f"offset 6 of 5 should be an error, got {codes}")
        message = consumer.poll(0.2)
        if message is not None and message.error():
            codes.add(message.error().code())
    consumer.close()


def main():
    with tempfile.TemporaryDirectory() as data_dir, Broker(data_dir) as broker:
        check_offsets(broker.address)
        check_waiting_reader_gets_new_messages_quickly(broker.address)
        check_simultaneous_clients(broker.address)
        problems = [line for line in broker.log if "ERROR" in line or "WARNING" in line]
        if problems:
            raise AssertionError(f"the broker logged problems: {problems[:5]}")
    print("OK: two producers and three readers at the same time, waiting readers and invalid offsets")


if __name__ == "__main__":
    main()
