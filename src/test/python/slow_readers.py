"""Checks that clients which do not read their answers cannot stop the broker for the others.

Usage: python src/test/python/slow_readers.py   (after `mvn package`)
"""

import os
import socket
import struct
import sys
import tempfile
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

# Much more than the threads that the broker has for all connections, which is one for each processor.
CONNECTIONS = 10 * os.cpu_count()


def ask_without_reading(host, port):
    connection = socket.socket()
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    connection.connect((host, port))
    all_topics = struct.pack(">hhihi", 3, 1, 1, -1, -1)
    connection.sendall((struct.pack(">i", len(all_topics)) + all_topics) * 3)
    return connection


def main():
    with tempfile.TemporaryDirectory() as data_dir, Broker(data_dir, heap="200m") as broker:
        # The answer has several hundred kilobytes, which do not fit in the buffers of the operating system.
        admin = AdminClient({"bootstrap.servers": broker.address})
        admin.create_topics([NewTopic("t", 10_000, 1)])["t"].result()
        host, port = broker.address.rsplit(":", 1)
        connections = [ask_without_reading(host, int(port)) for _ in range(CONNECTIONS)]
        time.sleep(1)
        for _ in range(5):
            try:
                AdminClient({"bootstrap.servers": broker.address}).list_topics("t", timeout=5)
            except KafkaException as e:
                sys.exit(f"FAILED: another client got no answer: {e}")
        for connection in connections:
            connection.close()
    print(f"OK: {CONNECTIONS} clients that did not read their answers did not disturb another one")


if __name__ == "__main__":
    main()
