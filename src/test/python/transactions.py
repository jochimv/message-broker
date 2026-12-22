"""Checks transactions with a real client, also while the broker is killed (kill -9) again and again.

Usage: python src/test/python/transactions.py [kills]   (after `mvn verify`)

The main check copies numbers from one topic to another. Every transaction contains some copies and the position
in the first topic. Some are aborted on purpose. In the end, every number must be there exactly once.
"""

import collections
import random
import subprocess
import sys
import tempfile
import threading
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

PARTITIONS = 3
NUMBERS = 3000


def transactional_producer(address, transactional_id):
    producer = Producer({"bootstrap.servers": address, "transactional.id": transactional_id, "linger.ms": 1,
                         "log_level": 0})
    producer.init_transactions(20)
    return producer


def read_all(address, topic, isolation):
    consumer = Consumer({"bootstrap.servers": address, "group.id": "reader", "enable.auto.commit": False,
                         "isolation.level": isolation, "enable.partition.eof": True})
    consumer.assign([TopicPartition(topic, p, 0) for p in range(PARTITIONS)])
    values, ended = [], set()
    while len(ended) < PARTITIONS:
        message = consumer.poll(10)
        if message is None:
            raise AssertionError("no messages for 10 seconds")
        if message.error():
            if message.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(message.error())
            ended.add(message.partition())
        else:
            values.append(message.value().decode())
    consumer.close()
    return values


def check_equal(actual, expected, what):
    if actual != expected:
        raise AssertionError(f"{what}: expected {expected}, got {actual}")


def check_visibility(address):
    producer = transactional_producer(address, "visibility")
    producer.begin_transaction()
    producer.produce("simple", b"committed", partition=0)
    producer.produce("simple", b"committed too", partition=1)
    producer.commit_transaction(10)
    producer.begin_transaction()
    producer.produce("simple", b"aborted", partition=0)
    producer.flush(10)
    producer.abort_transaction(10)
    producer.begin_transaction()
    producer.produce("simple", b"unfinished", partition=0)
    producer.flush(10)
    check_equal(sorted(read_all(address, "simple", "read_committed")), ["committed", "committed too"], "committed")
    check_equal(sorted(read_all(address, "simple", "read_uncommitted")),
                ["aborted", "committed", "committed too", "unfinished"], "everything")

    replacement = transactional_producer(address, "visibility")  # aborts the unfinished one
    try:
        producer.commit_transaction(10)
        raise AssertionError("a replaced producer could commit")
    except KafkaException as e:
        if not e.args[0].fatal():
            raise
    replacement.begin_transaction()
    replacement.produce("simple", b"after", partition=0)
    replacement.commit_transaction(10)
    check_equal(sorted(read_all(address, "simple", "read_committed")), ["after", "committed", "committed too"],
                "after the replacement")


def copy(address):
    """Starts again from the committed position after every error. Prints a line after every step."""
    while True:
        consumer = None
        try:
            producer = transactional_producer(address, "copy")
            consumer = Consumer({"bootstrap.servers": address, "group.id": "copy", "enable.auto.commit": False,
                                 "auto.offset.reset": "earliest", "isolation.level": "read_committed",
                                 "session.timeout.ms": 6000, "heartbeat.interval.ms": 300, "log_level": 0})
            consumer.subscribe(["input"])
            while True:
                messages = [m for m in consumer.consume(random.randint(1, 60), 0.2) if not m.error()]
                if not messages:
                    print("waiting", flush=True)
                    continue
                producer.begin_transaction()
                for message in messages:
                    producer.produce("output", message.value(), partition=random.randrange(PARTITIONS))
                producer.send_offsets_to_transaction(consumer.position(consumer.assignment()),
                                                     consumer.consumer_group_metadata(), 10)
                if random.random() < 0.2:
                    producer.flush(5)
                    producer.abort_transaction(10)
                    print("aborted", flush=True)
                    break  # reads the same messages again
                producer.commit_transaction(10)
                print("committed", flush=True)
        except KafkaException:
            print("interrupted", flush=True)
        finally:
            if consumer:
                consumer.close()


class Copier:
    """Runs copy() in its own process, and replaces the process when it is stuck.

    The client (librdkafka 2.16.0) sometimes waits forever in send_offsets_to_transaction after the broker was
    restarted: it waits for a connection that it has given up itself. Its own time limit does not help.
    """

    SILENCE = 12  # seconds; a step normally takes milliseconds

    def __init__(self, address):
        self.address = address
        self.counts = collections.Counter()
        self._start()

    def _start(self):
        self.started = self.last_step = time.monotonic()
        self.process = subprocess.Popen([sys.executable, __file__, "copy", self.address], stdout=subprocess.PIPE,
                                        text=True)
        threading.Thread(target=self._read_steps, args=(self.process,), daemon=True).start()

    def _read_steps(self, process):
        for line in process.stdout:
            self.counts[line.strip()] += 1
            self.last_step = time.monotonic()

    def replace_if_stuck(self, broker_started):
        """A process that never saw a restart of the broker has no excuse."""
        if time.monotonic() - self.last_step < self.SILENCE:
            return
        if self.started > broker_started:
            raise AssertionError(f"stuck although the broker kept running, {dict(self.counts)}")
        self.counts["stuck"] += 1
        self.stop()
        self._start()

    def stop(self):
        self.process.kill()
        self.process.wait()


def main():
    kills = int(sys.argv[1]) if len(sys.argv) > 1 else 8
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir) as broker:
            admin = AdminClient({"bootstrap.servers": broker.address})
            for future in admin.create_topics([NewTopic(t, PARTITIONS, 1) for t in ("simple", "input", "output")]
                                              ).values():
                future.result(10)
            check_visibility(broker.address)
            producer = Producer({"bootstrap.servers": broker.address})
            for i in range(NUMBERS):
                producer.produce("input", str(i).encode(), partition=i % PARTITIONS)
            check_equal(producer.flush(10), 0, "messages that are not stored")
            address = broker.address
            copier = Copier(address)
            time.sleep(random.uniform(0.5, 1.5))
        port = address.split(":")[1]
        try:
            for i in range(kills):
                broker_started = time.monotonic()
                with Broker(data_dir, f"--listen.port={port}"):
                    copier.replace_if_stuck(broker_started)
                    time.sleep(random.uniform(0.3, 2.5))
            with Broker(data_dir, f"--listen.port={port}") as broker:
                broker_started = time.monotonic()
                deadline = broker_started + 75
                while len(copied := read_all(address, "output", "read_committed")) < NUMBERS:
                    if time.monotonic() > deadline:
                        raise AssertionError(f"only {len(copied)} of {NUMBERS} were copied, {dict(copier.counts)}")
                    copier.replace_if_stuck(broker_started)
                    time.sleep(0.3)
                time.sleep(1)  # nothing else may arrive
                copied = read_all(address, "output", "read_committed")
        finally:
            copier.stop()
        check_equal(len(copied), NUMBERS, "number of copies")
        check_equal(sorted(map(int, copied)), list(range(NUMBERS)), "copies")
    print(f"OK: {NUMBERS} numbers were copied exactly once with {kills + 1} kills, "
          f"{copier.counts['committed']} transactions, {copier.counts['aborted']} aborted, "
          f"{copier.counts['interrupted']} interrupted and {copier.counts['stuck']} stuck")


if __name__ == "__main__":
    if sys.argv[1:2] == ["copy"]:
        copy(sys.argv[2])
    else:
        main()
