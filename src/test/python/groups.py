"""Checks consumer groups with real consumers: sharing partitions, taking over, and continuing after a restart.

Usage: python src/test/python/groups.py   (after `mvn verify`)
"""

import tempfile
import time

from confluent_kafka import OFFSET_INVALID, Consumer, ConsumerGroupState, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from broker_process import Broker
from messages import PARTITIONS, create_topic

SESSION_MS = 3000


class Member:
    """A consumer in a group that records which messages and partitions it got."""

    def __init__(self, address, topic, group="group", **options):
        self.numbers = []
        self.partitions = set()
        self.changes = 0
        self.consumer = Consumer({
            "bootstrap.servers": address, "group.id": group, "auto.offset.reset": "earliest",
            "enable.auto.commit": False, "session.timeout.ms": SESSION_MS, "heartbeat.interval.ms": 300} | options)
        self.consumer.subscribe([topic], on_assign=self._on_assign, on_revoke=self._on_revoke,
                                on_lost=self._on_revoke)

    def _on_assign(self, _, partitions):
        self.changes += 1
        self.partitions |= {p.partition for p in partitions}  # some strategies only report added ones

    def _on_revoke(self, _, partitions):
        self.changes += 1
        self.partitions -= {p.partition for p in partitions}

    def poll(self):
        message = self.consumer.poll(0.02)
        if message is None:
            return
        if message.error():
            if message.error().code() in (KafkaError._ALL_BROKERS_DOWN, KafkaError._TRANSPORT):
                return  # expected while the broker restarts
            if message.error().code() == KafkaError._MAX_POLL_EXCEEDED:
                return  # expected for the consumer that stops polling on purpose
            raise AssertionError(message.error())
        self.numbers.append(int(message.value()))
        self.consumer.commit(message, asynchronous=False)

    def close(self):
        self.consumer.close()


def poll_until(members, condition, what, timeout=15):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timeout: {what}; partitions {[m.partitions for m in members]}, "
                                 f"messages {[len(m.numbers) for m in members]}")
        for member in members:
            member.poll()


def send(address, topic, numbers):
    producer = Producer({"bootstrap.servers": address})
    for i in numbers:
        producer.produce(topic, str(i).encode(), partition=i % PARTITIONS)
    if producer.flush(10):
        raise AssertionError("not everything was confirmed")


def check_equal(actual, expected, what):
    if actual != expected:
        raise AssertionError(f"{what}: expected {expected}, got {actual}")


def check_continue_after_commit(address):
    create_topic(address, "continue")
    send(address, "continue", range(30))
    first = Member(address, "continue", "continue")
    poll_until([first], lambda: len(first.numbers) == 30, "the first consumer reads everything")
    first.close()
    send(address, "continue", range(30, 60))
    second = Member(address, "continue", "continue")
    poll_until([second], lambda: len(second.numbers) >= 30, "the second consumer continues")
    second.close()
    check_equal(sorted(second.numbers), list(range(30, 60)), "messages after the committed offsets")

    other = Member(address, "continue", "another group")
    poll_until([other], lambda: len(other.numbers) >= 60, "another group reads everything")
    other.close()
    check_equal(sorted(other.numbers), list(range(60)), "messages of another group")


def check_sharing(address, strategy):
    topic = f"share-{strategy}"
    create_topic(address, topic)
    options = {"partition.assignment.strategy": strategy, "group": topic}
    a, b, c = (Member(address, topic, **options) for _ in range(3))
    everything = set(range(PARTITIONS))
    poll_until([a, b, c], lambda: all(len(m.partitions) == 1 for m in (a, b, c))
               and a.partitions | b.partitions | c.partitions == everything, "three consumers share the partitions")
    send(address, topic, range(60))
    poll_until([a, b, c], lambda: len(a.numbers + b.numbers + c.numbers) >= 60, "three consumers read")

    c.close()  # says goodbye, so the others take over right away
    poll_until([a, b], lambda: a.partitions | b.partitions == everything and not a.partitions & b.partitions,
               "two consumers take over", SESSION_MS / 1000)
    send(address, topic, range(60, 120))
    poll_until([a, b], lambda: len(a.numbers + b.numbers + c.numbers) >= 120, "two consumers read")
    a.close()
    b.close()
    check_equal(sorted(a.numbers + b.numbers + c.numbers), list(range(120)), "every message is read exactly once")


def check_consumer_that_stops_polling_is_replaced(address):
    create_topic(address, "silent")
    options = {"group": "silent"}
    silent = Member(address, "silent", **options, **{"max.poll.interval.ms": SESSION_MS})
    poll_until([silent], lambda: len(silent.partitions) == PARTITIONS, "the first consumer gets everything")
    other = Member(address, "silent", **options)
    poll_until([other], lambda: len(other.partitions) == PARTITIONS, "the other consumer takes over")
    send(address, "silent", range(30))
    poll_until([other], lambda: len(other.numbers) >= 30, "the other consumer reads")
    # The first consumer polls again and gets a share back. Do not close it without this: closing a consumer right
    # after it missed its deadline sometimes hangs inside the client library, without waiting for the broker.
    poll_until([silent, other], lambda: 0 < len(silent.partitions) < PARTITIONS
               and silent.partitions | other.partitions == set(range(PARTITIONS)), "both share the partitions")
    other.close()
    silent.close()


def check_restart_with_a_fixed_name(address):
    """The others keep their partitions and do not even notice, also if the leader restarts."""
    create_topic(address, "fixed")
    names = ["first", "second", "third"]
    members = {n: Member(address, "fixed", "fixed", **{"group.instance.id": n}) for n in names}
    poll_until(members.values(), lambda: all(len(m.partitions) == 1 for m in members.values()), "all get a share")
    sent = 0
    received = []
    for name in names:
        before = {n: (m.partitions.copy(), m.changes) for n, m in members.items()}
        members[name].close()
        received += members[name].numbers
        members[name] = Member(address, "fixed", "fixed", **{"group.instance.id": name})
        poll_until(members.values(), lambda: members[name].partitions, "the restarted consumer gets its share")
        check_equal(members[name].partitions, before[name][0], "partitions of the restarted consumer")
        send(address, "fixed", range(sent, sent + 30))
        sent += 30
        poll_until(members.values(), lambda: sum(len(m.numbers) for m in members.values()) + len(received) >= sent,
                   "all read")
        for other in set(names) - {name}:
            check_equal((members[other].partitions, members[other].changes), before[other], f"what {other} noticed")
    admin = AdminClient({"bootstrap.servers": address})
    shown = admin.describe_consumer_groups(["fixed"], request_timeout=10)["fixed"].result()
    check_equal(sorted(m.group_instance_id for m in shown.members), names, "names that are shown")

    duplicate = Member(address, "fixed", "fixed", **{"group.instance.id": "third"})
    fenced = False
    deadline = time.monotonic() + 10
    while not fenced:
        if time.monotonic() > deadline:
            raise AssertionError("the replaced consumer was not told")
        duplicate.poll()
        message = members["third"].consumer.poll(0.02)
        fenced = message is not None and message.error() and message.error().code() == KafkaError._FATAL
    received += members.pop("third").numbers
    for member in [*members.values(), duplicate]:
        member.close()
        received += member.numbers
    check_equal(sorted(received), list(range(sent)), "every message is read exactly once")


def check_groups_are_shown(address):
    admin = AdminClient({"bootstrap.servers": address})
    listed = {g.group_id for g in admin.list_consumer_groups(request_timeout=10).result().valid}
    if not {"continue", "another group"} <= listed or "silent" not in listed:
        raise AssertionError(f"groups are missing: {listed}")
    member = Member(address, "continue", "shown")
    poll_until([member], lambda: len(member.partitions) == PARTITIONS, "the consumer gets everything")
    shown = admin.describe_consumer_groups(["shown"], request_timeout=10)["shown"].result()
    check_equal((shown.state, len(shown.members)), (ConsumerGroupState.STABLE, 1), "state and members")
    check_equal({p.partition for p in shown.members[0].assignment.topic_partitions}, set(range(PARTITIONS)),
                "partitions of the member")
    member.close()
    admin.delete_consumer_groups(["another group"], request_timeout=10)["another group"].result()
    if "another group" in {g.group_id for g in admin.list_consumer_groups(request_timeout=10).result().valid}:
        raise AssertionError("a deleted group is still there")
    check_equal(committed(address, "another group", "continue"), {p: OFFSET_INVALID for p in range(PARTITIONS)},
                "offsets of a deleted group")


def committed(address, group, topic):
    consumer = Consumer({"bootstrap.servers": address, "group.id": group})
    try:
        offsets = consumer.committed([TopicPartition(topic, p) for p in range(PARTITIONS)], timeout=10)
        return {o.partition: o.offset for o in offsets}
    finally:
        consumer.close()


def main():
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir) as broker:
            check_continue_after_commit(broker.address)
            for strategy in ("range", "roundrobin", "cooperative-sticky"):
                check_sharing(broker.address, strategy)
            check_consumer_that_stops_polling_is_replaced(broker.address)
            check_restart_with_a_fixed_name(broker.address)
            check_groups_are_shown(broker.address)
            create_topic(broker.address, "restart")
            send(broker.address, "restart", range(30))
            survivor = Member(broker.address, "restart", "restart")
            poll_until([survivor], lambda: len(survivor.numbers) == 30, "a consumer reads before the restart")
            problems = [line for line in broker.log if "ERROR" in line or "SEVERE" in line or "WARNING" in line]
            check_equal(problems, [], "problems in the log")
            port = broker.address.split(":")[1]
        # The broker was killed. The consumer stays, and has to find its way back into the group.
        with Broker(data_dir, f"--listen.port={port}") as broker:
            check_equal(committed(broker.address, "restart", "restart"), {p: 10 for p in range(PARTITIONS)},
                        "committed offsets after a restart")
            send(broker.address, "restart", range(30, 60))
            poll_until([survivor], lambda: len(survivor.numbers) >= 60, "the consumer continues after the restart")
            survivor.close()
            check_equal(sorted(survivor.numbers), list(range(60)), "messages around the restart")
    print("OK: consumers share partitions, take over from each other and continue after a restart")


if __name__ == "__main__":
    main()
