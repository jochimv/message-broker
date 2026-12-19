"""Kills the broker (kill -9) at random moments while clients write, restarts it and checks the data.

Usage: python src/test/python/crash.py [rounds] [seed]   (after `mvn verify`)

After every restart:
- every confirmed message is at its confirmed offset, and no message is there twice
- the offsets have no gaps, and messages of a partition are in the order of sending
- every confirmed topic exists
Unconfirmed messages and topics may or may not be there.

The seed repeats the same random decisions. The exact moment of a kill still depends on the computer, so a rare
failure may need several runs with its seed.
"""

import random
import sys
import tempfile
import threading
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker, kill_during_startup
from messages import read

PARTITIONS = 3
ARGUMENTS = ["--segment.max.bytes=30000"]  # small, so that kills also hit the start of a new segment


class Expected:
    """What the broker confirmed so far."""

    def __init__(self):
        self.offsets = {p: {} for p in range(PARTITIONS)}  # partition -> {offset: number}
        self.topics = {"crash"}
        self.next_number = 0


def write_until_killed(broker, expected, rng):
    # Every message is stored at most once: either the producer never retries, or it numbers its messages.
    once = {"enable.idempotence": True} if rng.random() < 0.5 else {"message.send.max.retries": 0}
    producer = Producer(once | {"bootstrap.servers": broker.address,
                                "linger.ms": rng.choice([0, 1, 5]), "message.timeout.ms": 5000})
    stop = threading.Event()

    def on_delivery(number):
        def callback(error, message):
            if error is None:
                offsets = expected.offsets[message.partition()]
                if message.offset() in offsets:
                    raise AssertionError(f"offset {message.offset()} was confirmed twice")
                offsets[message.offset()] = number
        return callback

    def create_topics():
        client = AdminClient({"bootstrap.servers": broker.address})
        for _ in range(3):
            if stop.is_set():
                return
            name = f"topic-{len(expected.topics)}-{time.monotonic_ns()}"
            try:
                client.create_topics([NewTopic(name, 1, 1)])[name].result(1)
                expected.topics.add(name)
            except Exception:
                return  # the broker is gone, so this topic is not confirmed

    creator = threading.Thread(target=create_topics)
    creator.start()
    threading.Timer(rng.uniform(0, 0.6), broker.kill).start()
    while broker.process.poll() is None:
        number = expected.next_number
        expected.next_number += 1
        value = f"{number}:".encode() + b"x" * rng.choice([0, 10, 100, 5000])
        try:
            producer.produce("crash", value, partition=number % PARTITIONS, on_delivery=on_delivery(number))
        except BufferError:
            pass
        producer.poll(0.002 if number % 10 == 0 else 0)  # not too fast, because every check reads everything
    stop.set()
    creator.join()
    producer.purge()
    producer.flush(10)


def check(broker, expected):
    metadata = AdminClient({"bootstrap.servers": broker.address}).list_topics(timeout=10)
    if missing := expected.topics - set(metadata.topics):
        raise AssertionError(f"confirmed topics are missing: {missing}")

    counts = end_offsets(broker.address)
    received = read(broker.address, "crash", {p: 0 for p in range(PARTITIONS)}, sum(counts.values()), 30)
    for partition, messages in received.items():
        if [m.offset() for m in messages] != list(range(counts[partition])):
            raise AssertionError(f"partition {partition}: the offsets have gaps")
        numbers = [int(m.value().split(b":")[0]) for m in messages]
        if any(a >= b for a, b in zip(numbers, numbers[1:])):
            raise AssertionError(f"partition {partition}: messages are repeated or out of order")
        for offset, number in expected.offsets[partition].items():
            if offset >= len(numbers) or numbers[offset] != number:
                found = numbers[offset] if offset < len(numbers) else "nothing"
                raise AssertionError(f"partition {partition}, offset {offset}: confirmed {number}, found {found}")
        # Unconfirmed messages that did survive must stay from now on.
        expected.offsets[partition] = dict(enumerate(numbers))


def end_offsets(address):
    consumer = Consumer({"bootstrap.servers": address, "group.id": "unused"})
    try:
        return {p: consumer.get_watermark_offsets(TopicPartition("crash", p), timeout=10)[1]
                for p in range(PARTITIONS)}
    finally:
        consumer.close()


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else random.randrange(1_000_000)
    rng = random.Random(seed)
    expected = Expected()
    confirmed = 0
    recovered = 0
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir, *ARGUMENTS) as broker:
            client = AdminClient({"bootstrap.servers": broker.address})
            client.create_topics([NewTopic("crash", PARTITIONS, 1)])["crash"].result(10)
        for i in range(rounds):
            try:
                if rng.random() < 0.2:
                    kill_during_startup(data_dir, rng.uniform(0, 0.5), *ARGUMENTS)
                before = sum(map(len, expected.offsets.values()))
                with Broker(data_dir, *ARGUMENTS) as broker:
                    recovered += any("Removing" in line for line in broker.log)
                    write_until_killed(broker, expected, rng)
                confirmed += sum(map(len, expected.offsets.values())) - before
                with Broker(data_dir, *ARGUMENTS) as broker:
                    recovered += any("Removing" in line for line in broker.log)
                    check(broker, expected)
            except Exception as e:
                sys.exit(f"FAILED in round {i + 1} with seed {seed}: {type(e).__name__}: {e}")
    print(f"OK: {rounds} rounds with seed {seed}, {confirmed} confirmed messages, "
          f"{len(expected.topics)} topics, {recovered} restarts removed a half-written end")


if __name__ == "__main__":
    main()
