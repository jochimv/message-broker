"""Deletes topics that clients are using, and kills the broker (kill -9) during deletions.

Usage: python src/test/python/delete.py [rounds]   (after `mvn verify`)

A topic is deleted completely or not at all, and a new topic with the same name never has old messages.
"""

import pathlib
import random
import sys
import tempfile
import threading

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

PARTITIONS = 5
ARGUMENTS = ["--segment.max.bytes=2000"]  # many files, so that a kill can hit in between


def write(address, topic, text, count, must_arrive=True):
    producer = Producer({"bootstrap.servers": address, "linger.ms": 0, "batch.num.messages": 5,
                         "message.timeout.ms": 10000, "topic.metadata.propagation.max.ms": 0})
    failures = []
    for i in range(count):
        try:
            producer.produce(topic, text.encode(), partition=i % PARTITIONS,
                             on_delivery=lambda error, _: failures.append(error) if error else None)
        except KafkaException:  # the client already knows that the topic is gone
            if must_arrive:
                raise
        producer.poll(0 if i % 20 else 0.001)
    left = producer.flush(15)
    if must_arrive and (failures or left):
        raise AssertionError(f"messages were not stored: {left} waiting, {failures[:1]}")


def read_all(address, topic):
    consumer = Consumer({"bootstrap.servers": address, "group.id": "g", "enable.auto.commit": False,
                         "enable.partition.eof": True})
    consumer.assign([TopicPartition(topic, p, 0) for p in range(PARTITIONS)])
    values, ended = [], 0
    while ended < PARTITIONS:
        message = consumer.poll(10)
        if message is None:
            raise AssertionError("no messages for 10 seconds")
        if message.error():
            if message.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(message.error())
            ended += 1
        else:
            values.append(message.value().decode())
    consumer.close()
    return values


def delete_while_in_use(broker, admin):
    for i in range(5):
        admin.create_topics([NewTopic("busy", PARTITIONS, 1)])["busy"].result(10)
        writers = [threading.Thread(target=write, args=(broker.address, "busy", f"old {i}", 3000, False))
                   for _ in range(2)]
        for writer in writers:
            writer.start()
        admin.delete_topics(["busy"])["busy"].result(10)
        admin.create_topics([NewTopic("busy", PARTITIONS, 1)])["busy"].result(10)
        admin.delete_topics(["busy"])["busy"].result(10)
        for writer in writers:
            writer.join()
    if errors := [line for line in broker.log if "ERROR" in line or "SEVERE" in line]:
        raise AssertionError(f"the broker reported errors: {errors[:3]}")


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 15
    finished = 0
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir, *ARGUMENTS) as broker:
            admin = AdminClient({"bootstrap.servers": broker.address})
            delete_while_in_use(broker, admin)
            admin.create_topics([NewTopic("t", PARTITIONS, 1)])["t"].result(10)
            write(broker.address, "t", "round -1", 200)
        for i in range(rounds):
            with Broker(data_dir, *ARGUMENTS) as broker:
                admin = AdminClient({"bootstrap.servers": broker.address})
                admin.list_topics(timeout=10)  # connects, so that the deletion starts at once
                deletion = admin.delete_topics(["t"], request_timeout=2)["t"]
                threading.Event().wait(random.uniform(0, 0.03))
                broker.kill()
                confirmed = deletion.done() and deletion.exception() is None
            with Broker(data_dir, *ARGUMENTS) as broker:
                admin = AdminClient({"bootstrap.servers": broker.address})
                if "t" in admin.list_topics(timeout=10).topics:
                    if confirmed:
                        raise AssertionError(f"round {i}: a deleted topic came back")
                    if (values := read_all(broker.address, "t")) != [f"round {i - 1}"] * 200:
                        raise AssertionError(f"round {i}: the topic is damaged, {len(values)} messages")
                    admin.delete_topics(["t"])["t"].result(10)
                else:
                    finished += 1
                if left := list(pathlib.Path(data_dir).glob("t-*")):
                    raise AssertionError(f"round {i}: files are left: {left}")
                admin.create_topics([NewTopic("t", PARTITIONS, 1)])["t"].result(10)
                write(broker.address, "t", f"round {i}", 200)
                if read_all(broker.address, "t") != [f"round {i}"] * 200:
                    raise AssertionError(f"round {i}: the new topic has old messages")
    print(f"OK: topics in use can be deleted, and {rounds} kills left {finished} topics deleted, the rest intact")


if __name__ == "__main__":
    main()
