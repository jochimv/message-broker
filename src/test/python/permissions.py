"""Checks with a real client that users can only do what the permissions file says.

Usage: python src/test/python/permissions.py   (after `mvn verify`)
"""

import pathlib
import tempfile
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic

from broker_process import Broker
from login import add_user

PERMISSIONS = """
# the shop writes orders, and the office reads them
root: admin
shop: write orders, transaction shop-*
office: read orders*, group office
"""
NO_TOPIC, NO_GROUP, NO_TRANSACTION = (KafkaError.TOPIC_AUTHORIZATION_FAILED, KafkaError.GROUP_AUTHORIZATION_FAILED,
                                      KafkaError.TRANSACTIONAL_ID_AUTHORIZATION_FAILED)


def options(broker, user):
    return {"bootstrap.servers": broker.address, "security.protocol": "SASL_PLAINTEXT", "log_level": 0,
            "sasl.mechanism": "SCRAM-SHA-256", "sasl.username": user, "sasl.password": user + "'s password"}


def expect(code, action, what):
    try:
        action()
    except KafkaException as e:
        if e.args[0].code() == code:
            return
        raise AssertionError(f"{what}: {e}") from e
    raise AssertionError(f"{what} was possible")


def produce(broker, user, topic, **more):
    """Returns the error, or None."""
    errors = []
    producer = Producer(options(broker, user) | {"message.timeout.ms": 10_000} | more)
    producer.produce(topic, b"value", on_delivery=lambda error, _: errors.append(error))
    producer.flush(15)
    return errors[0].code() if errors[0] else None


def read(broker, user, topic, group):
    """Returns the first message, or the code of the first error."""
    consumer = Consumer(options(broker, user) | {"group.id": group, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    try:
        message = consumer.poll(15)
        if message is None:
            raise AssertionError(f"{user} got neither a message nor an error for {topic} as {group}")
        if message.error():
            return message.error().code()
        consumer.commit(message, asynchronous=False)
        return message.value()
    finally:
        consumer.close()


def check(actual, expected, what):
    if actual != expected:
        raise AssertionError(f"{what}: expected {expected}, got {actual}")


def change_settings(client):
    entry = ConfigEntry("retention.ms", "1", incremental_operation=AlterConfigOpType.SET)
    resource = ConfigResource(ConfigResource.Type.TOPIC, "orders", incremental_configs=[entry])
    next(iter(client.incremental_alter_configs([resource]).values())).result(10)


def main():
    with tempfile.TemporaryDirectory() as directory:
        directory = pathlib.Path(directory)
        users, permissions = directory / "users", directory / "permissions"
        for user in ("root", "shop", "office", "eve"):
            add_user(users, user, user + "'s password")
        permissions.write_text(PERMISSIONS)
        with Broker(directory / "data", f"--users.file={users}", f"--permissions.file={permissions}") as broker:
            root, shop, office, eve = (AdminClient(options(broker, u)) for u in ("root", "shop", "office", "eve"))
            expect(NO_TOPIC, lambda: shop.create_topics([NewTopic("orders", 1, 1)])["orders"].result(10),
                   "shop creating a topic")
            for topic in ("orders", "secret"):
                root.create_topics([NewTopic(topic, 1, 1)])[topic].result(10)
            check([sorted(c.list_topics(timeout=10).topics) for c in (root, shop, office, eve)],
                  [["orders", "secret"], ["orders"], ["orders"], []], "visible topics")

            check(produce(broker, "shop", "orders"), None, "shop writing orders")
            check(produce(broker, "office", "orders"), NO_TOPIC, "office writing orders")
            check(produce(broker, "shop", "secret"), NO_TOPIC, "shop writing secret")
            check(produce(broker, "shop", "orders", **{"enable.idempotence": True}), None, "shop numbering messages")
            check(read(broker, "office", "orders", "office"), b"value", "office reading orders")
            check(read(broker, "office", "orders", "other"), NO_GROUP, "office reading orders as another group")
            check(read(broker, "office", "secret", "office"), NO_TOPIC, "office reading secret")

            writer = Producer(options(broker, "shop") | {"transactional.id": "shop-1"})
            writer.init_transactions(10)
            writer.begin_transaction()
            writer.produce("orders", b"in a transaction")
            writer.commit_transaction(10)
            other = Producer(options(broker, "shop") | {"transactional.id": "office-1"})
            expect(NO_TRANSACTION, lambda: other.init_transactions(10), "shop using another transactional ID")

            expect(NO_TOPIC, lambda: change_settings(office), "office changing settings")
            expect(NO_TOPIC, lambda: next(iter(office.delete_records([TopicPartition("orders", 0, 1)]).values()))
                   .result(10), "office deleting messages")
            expect(NO_TOPIC, lambda: office.delete_topics(["orders"])["orders"].result(10), "office deleting a topic")
            expect(NO_GROUP, lambda: office.delete_consumer_groups(["office"])["office"].result(10),
                   "office deleting its group")

            check(produce(broker, "eve", "orders"), NO_TOPIC, "eve writing orders")
            permissions.write_text(PERMISSIONS.replace("office:", "eve: write *\noffice:"))
            time.sleep(2)
            check(produce(broker, "eve", "orders"), None, "eve writing orders with the new permission")
    print("OK: every user could do what the file allows, and nothing else")


if __name__ == "__main__":
    main()
