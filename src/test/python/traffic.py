"""Checks that a fast client is slowed down to the limit, loses nothing, and does not slow down another user.

Usage: python src/test/python/traffic.py   (after `mvn verify`)
"""

import pathlib
import tempfile
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker
from login import add_user

LIMIT = 2_000_000
MESSAGES = 200
SIZE = 50_000  # so all messages have 10 MB


def settings(broker, user):
    return {"bootstrap.servers": broker.address, "security.protocol": "SASL_PLAINTEXT", "sasl.username": user,
            "sasl.mechanism": "SCRAM-SHA-256", "sasl.password": "secret"}


def expect_seconds(what, seconds):
    expected = MESSAGES * SIZE / LIMIT
    # A second at full speed is free, and so is what follows the last request.
    if not expected - 2.5 < seconds < expected + 5:
        raise AssertionError(f"{what} took {seconds:.1f} s instead of about {expected:.1f} s")


def main():
    with tempfile.TemporaryDirectory() as directory:
        users = pathlib.Path(directory) / "users"
        for user in ("busy", "quiet"):
            add_user(users, user, "secret")
        with Broker(pathlib.Path(directory) / "data", f"--users.file={users}",
                    f"--client.max.bytes.per.second={LIMIT}") as broker:
            admin = AdminClient(settings(broker, "quiet"))
            admin.create_topics([NewTopic("t", 1, 1)])["t"].result(10)
            busy = Producer(settings(broker, "busy") | {"batch.size": 200_000, "enable.idempotence": True})
            quiet = Producer(settings(broker, "quiet"))
            quiet.list_topics(timeout=10)

            start = time.monotonic()
            for i in range(MESSAGES):
                busy.produce("t", b"%06d" % i + b"x" * (SIZE - 6))
            busy.flush(1)
            quiet_start = time.monotonic()
            quiet.produce("t", b"quiet")
            if quiet.flush(10) != 0 or time.monotonic() - quiet_start > 1:
                raise AssertionError("another user had to wait too")
            if busy.flush(60) != 0:
                raise AssertionError("not all messages were confirmed")
            expect_seconds("sending", time.monotonic() - start)

            consumer = Consumer(settings(broker, "busy") | {"group.id": "unused", "enable.auto.commit": False,
                                                            "fetch.message.max.bytes": 500_000})
            consumer.assign([TopicPartition("t", 0, 0)])
            start = time.monotonic()
            numbers = []
            while len(numbers) < MESSAGES:
                message = consumer.poll(30)
                if message is None or message.error():
                    raise AssertionError(f"got {message and message.error()} after {len(numbers)} messages")
                if message.value() != b"quiet":
                    numbers.append(int(message.value()[:6]))
            expect_seconds("reading", time.monotonic() - start)
            consumer.close()
            if numbers != list(range(MESSAGES)):
                raise AssertionError("the messages are not the same or not in order")
    print(f"OK: {MESSAGES * SIZE / 1e6:.0f} MB were sent and read at the allowed speed, and another user was not slower")


if __name__ == "__main__":
    main()
