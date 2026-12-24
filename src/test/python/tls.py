"""Checks encrypted connections with a real client, and that clients without them get nothing.

Usage: python src/test/python/tls.py   (after `mvn verify`)
"""

import os
import pathlib
import subprocess
import tempfile

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

PASSWORD = "secret"


def keytool(*arguments):
    tool = os.path.join(os.environ["JAVA_HOME"], "bin", "keytool") if "JAVA_HOME" in os.environ else "keytool"
    subprocess.run([tool, *arguments, "-storepass", PASSWORD], check=True, stderr=subprocess.DEVNULL)


def create_keys(directory, name):
    """Returns the file for the broker, and the certificate that clients have to trust."""
    keys, certificate = directory / f"{name}.p12", directory / f"{name}.pem"
    keytool("-genkeypair", "-alias", "broker", "-keyalg", "RSA", "-dname", "CN=localhost", "-ext",
            "SAN=DNS:localhost,IP:127.0.0.1", "-validity", "2", "-storetype", "PKCS12", "-keystore", str(keys))
    keytool("-exportcert", "-rfc", "-alias", "broker", "-keystore", str(keys), "-file", str(certificate))
    return keys, certificate


def can_connect(options):
    try:
        AdminClient(options | {"log_level": 0}).list_topics(timeout=3)
        return True
    except KafkaException:
        return False


def main():
    with tempfile.TemporaryDirectory() as directory:
        directory = pathlib.Path(directory)
        keys, certificate = create_keys(directory, "broker")
        _, other_certificate = create_keys(directory, "other")
        with Broker(directory / "data", f"--tls.keystore={keys}", f"--tls.keystore.password={PASSWORD}") as broker:
            plain = {"bootstrap.servers": broker.address}
            tls = plain | {"security.protocol": "SSL", "ssl.ca.location": str(certificate)}
            admin = AdminClient(tls)  # must stay referenced until the answer is there
            admin.create_topics([NewTopic("t", 1, 1)])["t"].result(10)
            producer = Producer(tls)
            values = [str(i).encode() * 100 for i in range(5000)]
            for value in values:
                producer.produce("t", value)
                producer.poll(0)
            if producer.flush(20):
                raise AssertionError("not everything was confirmed")
            consumer = Consumer(tls | {"group.id": "g", "auto.offset.reset": "earliest"})
            consumer.subscribe(["t"])
            received = []
            while len(received) < len(values):
                message = consumer.poll(10)
                if message is None or message.error():
                    raise AssertionError(f"cannot read: {message and message.error()}")
                received.append(message.value())
            consumer.close()
            if received != values:
                raise AssertionError("the messages changed")
            if not can_connect(tls):
                raise AssertionError("an encrypted connection failed")
            if can_connect(plain):
                raise AssertionError("a connection without encryption was accepted")
            if can_connect(tls | {"ssl.ca.location": str(other_certificate)}):
                raise AssertionError("the client accepted a certificate that it does not trust")
    print("OK: messages were sent and read over encrypted connections, and others were refused")


if __name__ == "__main__":
    main()
