"""Checks topics with a real admin client: create, list, restart, create again.

Usage: python src/test/python/topics.py   (after `mvn verify`)
"""

import tempfile

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import (AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, NewPartitions,
                                   NewTopic)

from broker_process import Broker


def create(address, topic, **options):
    """Returns None if the topic was created, or the error code."""
    client = AdminClient({"bootstrap.servers": address})
    future = client.create_topics([topic], request_timeout=10, **options)[topic.topic]
    try:
        future.result()
        return None
    except KafkaException as e:
        return e.args[0].code()


def add_partitions(address, name, count):
    """Returns None if it worked, or the error code."""
    client = AdminClient({"bootstrap.servers": address})
    future = client.create_partitions([NewPartitions(name, count)], request_timeout=10)[name]
    try:
        future.result()
        return None
    except KafkaException as e:
        return e.args[0].code()


def change_setting(address, topic, name, value):
    """Returns None if it worked, or the error code. The value None resets the setting."""
    client = AdminClient({"bootstrap.servers": address})
    operation = AlterConfigOpType.DELETE if value is None else AlterConfigOpType.SET
    resource = ConfigResource(ConfigResource.Type.TOPIC, topic, incremental_configs=[
        ConfigEntry(name, value, incremental_operation=operation)])
    try:
        client.incremental_alter_configs([resource], request_timeout=10)[resource].result()
        return None
    except KafkaException as e:
        return e.args[0].code()


def settings(address, topic):
    client = AdminClient({"bootstrap.servers": address})
    resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
    entries = client.describe_configs([resource], request_timeout=10)[resource].result()
    return {name: entry.value for name, entry in entries.items()}


def list_topics(address, name=None):
    metadata = AdminClient({"bootstrap.servers": address}).list_topics(topic=name, timeout=10)
    return {t.topic: (t.error.code() if t.error else None, sorted(t.partitions)) for t in metadata.topics.values()}


def check(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {expected}, got {actual}")


def main():
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir) as broker:
            check(list_topics(broker.address), {})
            check(create(broker.address, NewTopic("orders", 3, 1)), None)
            check(create(broker.address, NewTopic("dry-run", 1, 1), validate_only=True), None)
            check(list_topics(broker.address), {"orders": (None, [0, 1, 2])})
        with Broker(data_dir) as broker:
            check(list_topics(broker.address), {"orders": (None, [0, 1, 2])})
            check(create(broker.address, NewTopic("orders", 3, 1)), KafkaError.TOPIC_ALREADY_EXISTS)
            check(create(broker.address, NewTopic("bad name", 1, 1)), KafkaError.TOPIC_EXCEPTION)
            check(create(broker.address, NewTopic("copies", 1, 2)), KafkaError.INVALID_REPLICATION_FACTOR)
            check(create(broker.address, NewTopic("settings", 1, 1, config={"cleanup.policy": "sometimes"})),
                  KafkaError.INVALID_CONFIG)
            check(create(broker.address, NewTopic("latest", 1, 1, config={"cleanup.policy": "compact"})), None)
            check(settings(broker.address, "latest")["cleanup.policy"], "compact")
            check(list_topics(broker.address, "missing"), {"missing": (KafkaError.UNKNOWN_TOPIC_OR_PART, [])})
            check(list_topics(broker.address), {"orders": (None, [0, 1, 2]), "latest": (None, [0])})
            check(add_partitions(broker.address, "orders", 5), None)
            check(add_partitions(broker.address, "orders", 5), KafkaError.INVALID_PARTITIONS)
            check(add_partitions(broker.address, "missing", 5), KafkaError.UNKNOWN_TOPIC_OR_PART)
            check(settings(broker.address, "orders"),
                  {"retention.ms": "-1", "retention.bytes": "-1", "cleanup.policy": "delete"})
            check(change_setting(broker.address, "orders", "retention.ms", "1000"), None)
            check(change_setting(broker.address, "orders", "retention.bytes", "2000"), None)
            check(change_setting(broker.address, "orders", "retention.ms", None), None)
            check(change_setting(broker.address, "orders", "cleanup.policy", "sometimes"), KafkaError.INVALID_CONFIG)
            check(change_setting(broker.address, "orders", "cleanup.policy", "compact"), None)
            check(change_setting(broker.address, "x", "retention.ms", "1"), KafkaError.UNKNOWN_TOPIC_OR_PART)
        with Broker(data_dir, "--retention.ms=5000") as broker:
            check(list_topics(broker.address), {"orders": (None, [0, 1, 2, 3, 4]), "latest": (None, [0])})
            check(settings(broker.address, "orders"),
                  {"retention.ms": "5000", "retention.bytes": "2000", "cleanup.policy": "compact"})
    print("OK: topics are created, grow, survive a restart and are refused when invalid")


if __name__ == "__main__":
    main()
