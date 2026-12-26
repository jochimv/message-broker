"""Checks that many large messages at once do not use up the broker's memory, also when some clients get stuck.

Usage: python src/test/python/memory.py   (after `mvn verify`)
"""

import concurrent.futures
import os
import socket
import struct
import tempfile

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

CLIENTS = 20
MESSAGES = 5  # for each client
MESSAGE_BYTES = 5_000_000
PARTITIONS = 4


def connect(address):
    host, port = address.rsplit(":", 1)
    return socket.create_connection((host, int(port)), timeout=10)


def stop_while_sending(address):
    """Announces a request of 50 MB, but sends only the start of it."""
    connection = connect(address)
    connection.sendall(struct.pack(">i", 50_000_000) + bytes(100_000))
    return connection


def never_read(address):
    """Asks for 50 MB and does not read the answer."""
    body = struct.pack(">hhih", 1, 4, 1, -1)  # Fetch version 4, no client name
    body += struct.pack(">iiiib", -1, 1000, 1, 50_000_000, 0)
    body += struct.pack(">ih1si", 1, 1, b"t", PARTITIONS)
    for partition in range(PARTITIONS):
        body += struct.pack(">iqi", partition, 0, 50_000_000)
    connection = connect(address)
    connection.sendall(struct.pack(">i", len(body)) + body)
    return connection


def ask_about_many_topics(address):
    """Asks for 20 million topics with empty names. In Java, that would take many times the 40 MB of the request."""
    names = 20_000_000
    body = struct.pack(">hhihi", 3, 1, 1, -1, names) + bytes(2 * names)  # Metadata version 1
    with connect(address) as connection:
        try:
            connection.sendall(struct.pack(">i", len(body)) + body)
            answer = connection.recv(1)
        except ConnectionError:
            return
        if answer:
            raise AssertionError("the request was not refused")


def send(address, client):
    """Returns the messages by their first bytes, which are unique."""
    errors = []
    producer = Producer({"bootstrap.servers": address, "message.max.bytes": 20_000_000})
    sent = {}
    for i in range(MESSAGES):
        message = b"%d-%d " % (client, i) + os.urandom(MESSAGE_BYTES)
        sent[message[:20]] = hash(message)
        producer.produce("t", message, partition=client % PARTITIONS,
                         on_delivery=lambda error, _: error and errors.append(error))
        producer.flush()
    if errors:
        raise AssertionError(f"could not send: {errors}")
    return sent


def read(address, client, expected):
    consumer = Consumer({"bootstrap.servers": address, "group.id": f"unused-{client}", "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "fetch.message.max.bytes": 50_000_000})
    consumer.assign([TopicPartition("t", partition, 0) for partition in range(PARTITIONS)])
    received = {}
    while len(received) < len(expected):
        message = consumer.poll(30)
        if message is None or message.error():
            raise AssertionError(f"got only {len(received)} messages: {message and message.error()}")
        received[message.value()[:20]] = hash(message.value())
    consumer.close()
    if received != expected:
        raise AssertionError("the messages changed")


def main():
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as data_dir, \
            Broker(data_dir, "--connections.max.idle.ms=3000", heap="200m") as broker, \
            concurrent.futures.ThreadPoolExecutor(CLIENTS) as threads:
        address = broker.address
        admin = AdminClient({"bootstrap.servers": address})
        admin.create_topics([NewTopic("t", PARTITIONS, 1)])["t"].result(10)

        stuck = [stop_while_sending(address) for _ in range(3)]
        sent = {}
        for messages in threads.map(lambda client: send(address, client), range(CLIENTS)):
            sent.update(messages)
        stuck += [never_read(address) for _ in range(10)]
        # Each client holds many messages, so only a few of them read at the same time.
        list(threads.map(lambda client: read(address, client, sent), range(4)))

        list(threads.map(lambda _: ask_about_many_topics(address), range(3)))
        for connection in stuck:
            connection.close()
        problems = [line for line in broker.log if "OutOfMemory" in line or "internal error" in line]
        if problems:
            raise AssertionError("\n".join(problems))
    print(f"OK: {CLIENTS} clients sent {len(sent) * MESSAGE_BYTES // 1_000_000} MB to a broker with 200 MB of memory, "
          "and all of it could be read")


if __name__ == "__main__":
    main()
