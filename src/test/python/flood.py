"""Checks that a client that stores as much as it can neither stops the broker nor keeps it from starting again.

It invents group members, committed offsets, transactional IDs and producers, and leaves requests that wait for a long
time. The broker gets little memory. Afterwards ordinary clients still have to work.

Usage: python src/test/python/flood.py   (after `mvn verify`)
"""

import socket
import struct
import tempfile
import time

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

SECONDS_PER_FLOOD = 3
PARTITIONS = 200
COORDINATOR_NOT_AVAILABLE = 15


def text(value):
    return struct.pack(">h", len(value)) + value


def request(api, version, body):
    content = struct.pack(">hhih", api, version, 1, -1) + body
    return struct.pack(">i", len(content)) + content


class Connection:
    def __init__(self, broker):
        host, port = broker.address.split(":")
        self.socket = socket.create_connection((host, int(port)), timeout=20)

    def _receive(self, count):
        data = b""
        while len(data) < count:
            part = self.socket.recv(count - len(data))
            if not part:
                raise AssertionError("the broker closed the connection")
            data += part
        return data

    def ask(self, content):
        self.socket.sendall(content)
        return self._receive(struct.unpack(">i", self._receive(4))[0])


def join(number, size, rebalance_millis=1000):
    return request(11, 2, text(b"group %d" % number) + struct.pack(">ii", 1_800_000, rebalance_millis) + text(b"")
                   + text(b"consumer") + struct.pack(">i", 1) + text(b"range") + struct.pack(">i", size) + bytes(size))


def commit(number):
    offsets = b"".join(struct.pack(">iq", i, 5) + text(b"x" * 4096) for i in range(PARTITIONS))
    return request(8, 2, text(b"offsets %d" % number) + struct.pack(">i", -1) + text(b"") + struct.pack(">q", -1)
                   + struct.pack(">i", 1) + text(b"t") + struct.pack(">i", PARTITIONS) + offsets)


def start_transactions(number):
    return request(22, 0, text(b"%d " % number + b"x" * 32_000) + struct.pack(">i", 60_000))


def flood(broker, name, create, error_at):
    """Sends requests until the broker has refused some, but for at least a few seconds."""
    connection = Connection(broker)
    accepted = refused = 0
    end = time.monotonic() + SECONDS_PER_FLOOD
    while time.monotonic() < end or not refused:
        if time.monotonic() > end + 30:
            raise AssertionError(f"{name}: nothing was refused after {accepted} requests")
        error = struct.unpack(">h", connection.ask(create(accepted + refused))[error_at:][:2])[0]
        if error not in (0, COORDINATOR_NOT_AVAILABLE):
            raise AssertionError(f"{name}: error {error}")
        accepted += error == 0
        refused += error != 0
    print(f"{name}: {accepted} accepted, {refused} refused")


def check_ordinary_clients(broker, round_number):
    producer = Producer({"bootstrap.servers": broker.address, "message.timeout.ms": 10_000})
    value = b"%d" % round_number * 200_000  # large, so it needs memory that requests have to share
    producer.produce("t", value, partition=0)
    if producer.flush(15):
        raise AssertionError("a message was not confirmed")
    consumer = Consumer({"bootstrap.servers": broker.address, "group.id": "used", "auto.offset.reset": "earliest"})
    consumer.subscribe(["t"])
    message = consumer.poll(20)
    if message is None or message.error() or message.value() != value:
        raise AssertionError(f"cannot read: {message and message.error()}")
    consumer.commit(asynchronous=False)
    consumer.close()


def main():
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir, heap="100m") as broker:
            admin = AdminClient({"bootstrap.servers": broker.address})
            admin.create_topics([NewTopic("t", PARTITIONS, 1)])["t"].result(20)
            check_ordinary_clients(broker, 1)  # so its offsets are known already
            flood(broker, "offsets", commit, -2)
            flood(broker, "transactional IDs", start_transactions, 8)
            waiting = [Connection(broker) for _ in range(40)]
            for connection in waiting:
                connection.socket.sendall(join(0, 70_000, 1_800_000))  # wait for each other for half an hour
            time.sleep(1)
            flood(broker, "group members", lambda number: join(1 + number, 500_000), 8)
            producer = Producer({"bootstrap.servers": broker.address, "message.timeout.ms": 10_000})
            producer.produce("t", b"x" * 500_000, partition=1)
            if producer.flush(15):
                raise AssertionError("a message was not confirmed during the flood")
            if any("OutOfMemoryError" in line for line in broker.log):
                raise AssertionError("the memory ran out")
        with Broker(data_dir, heap="100m") as broker:
            check_ordinary_clients(broker, 2)
            if any("OutOfMemoryError" in line for line in broker.log):
                raise AssertionError("the memory ran out after the restart")
    print("OK: the broker refused what was too much, and still worked, also after a restart")


if __name__ == "__main__":
    main()
