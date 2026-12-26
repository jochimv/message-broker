"""Checks logins with a real client, with and without encryption.

Usage: python src/test/python/login.py   (after `mvn verify`)
"""

import pathlib
import subprocess
import tempfile
import time

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import ROOT, Broker, java
from tls import PASSWORD, create_keys


def add_user(users, name, password):
    subprocess.run([java(), "-jar", str(ROOT / "target" / "broker.jar"), "add-user", str(users), name],
                   input=(password + "\n").encode(), check=True, stdout=subprocess.DEVNULL)


def can_use(options):
    """Tries to list the topics. The first error of a refused login is not final, so this waits for the time limit."""
    try:
        AdminClient(options | {"log_level": 0}).list_topics(timeout=4)
        return True
    except KafkaException:
        return False


def check(broker, protocol, options, mechanisms):
    base = {"bootstrap.servers": broker.address} | options
    for mechanism in ("SCRAM-SHA-256", "PLAIN"):
        login = base | {"security.protocol": f"SASL_{protocol}", "sasl.mechanism": mechanism}
        for name, password, expected in [("ann", "ann's password", True), ("bob", "p\u00e4ss,w=rd", True),
                                         ("ann", "wrong", False), ("eve", "ann's password", False)]:
            allowed = can_use(login | {"sasl.username": name, "sasl.password": password})
            if allowed != (expected and mechanism in mechanisms):
                raise AssertionError(f"{protocol} {mechanism} {name} with {password!r}: {allowed}")
    if can_use(base | {"security.protocol": protocol}):
        raise AssertionError(f"{protocol}: no login was necessary")

    login = base | {"security.protocol": f"SASL_{protocol}", "sasl.mechanism": "SCRAM-SHA-256",
                    "sasl.username": "ann", "sasl.password": "ann's password"}
    admin = AdminClient(login)
    admin.create_topics([NewTopic(protocol, 1, 1)])[protocol].result(10)
    producer = Producer(login)
    for i in range(1000):
        producer.produce(protocol, str(i).encode())
    if producer.flush(10):
        raise AssertionError("not everything was confirmed")


def check_removed_user(broker, users):
    login = {"bootstrap.servers": broker.address, "security.protocol": "SASL_PLAINTEXT",
             "sasl.mechanism": "SCRAM-SHA-256", "sasl.username": "tim", "sasl.password": "tim's", "log_level": 0}
    if can_use(login):
        raise AssertionError("an unknown user could connect")
    add_user(users, "tim", "tim's")
    time.sleep(2)
    connected = AdminClient(login)
    connected.list_topics(timeout=4)
    users.write_text("".join(line for line in users.open() if not line.startswith("tim")))
    time.sleep(2)
    try:
        connected.list_topics(timeout=4)
    except KafkaException:
        return
    raise AssertionError("a removed user could go on")


def main():
    with tempfile.TemporaryDirectory() as directory:
        directory = pathlib.Path(directory)
        users = directory / "users"
        add_user(users, "ann", "an old password")
        add_user(users, "ann", "ann's password")
        add_user(users, "bob", "p\u00e4ss,w=rd")
        keys, certificate = create_keys(directory, "broker")
        with Broker(directory / "data", f"--users.file={users}") as broker:
            check(broker, "PLAINTEXT", {}, ["SCRAM-SHA-256"])
            check_removed_user(broker, users)
        with Broker(directory / "data", f"--users.file={users}", f"--tls.keystore={keys}",
                    f"--tls.keystore.password={PASSWORD}") as broker:
            check(broker, "SSL", {"ssl.ca.location": str(certificate)}, ["SCRAM-SHA-256", "PLAIN"])
    print("OK: only users with the right password could connect, with and without encryption, and only until removed")


if __name__ == "__main__":
    main()
