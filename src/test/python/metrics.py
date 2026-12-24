"""Compares the metrics page with what a real client did, also after a restart.

Usage: python src/test/python/metrics.py   (after `mvn verify`)
"""

import re
import tempfile
import urllib.request

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from broker_process import Broker

GROUP = 'odd "name" \\ with\nnew line'


def read_page(broker):
    """Returns the numbers by name and labels."""
    url = next(match[0] for match in (re.search(r"http://\S+/metrics", line) for line in broker.log) if match)
    values = {}
    for line in urllib.request.urlopen(url, timeout=10).read().decode().splitlines():
        if not line.startswith("#"):
            key, value = line.rsplit(" ", 1)
            values[key] = float(value)
    return values


def expect(values, expected):
    for key, value in expected.items():
        if values.get(key) != value:
            raise AssertionError(f"{key} is {values.get(key)}, expected {value}")


def main():
    group = GROUP.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    offsets = {
        'broker_partition_start_offset{topic="t",partition="0"}': 30,
        'broker_partition_end_offset{topic="t",partition="0"}': 100,
        'broker_partition_end_offset{topic="t",partition="1"}': 5,
        f'broker_group_committed_offset{{group="{group}",topic="t",partition="0"}}': 40,
        f'broker_group_lag{{group="{group}",topic="t",partition="0"}}': 60,
        "broker_partitions_unavailable": 0,
    }
    with tempfile.TemporaryDirectory() as data_dir:
        with Broker(data_dir, "--metrics.port=0") as broker:
            settings = {"bootstrap.servers": broker.address}
            admin = AdminClient(settings)
            admin.create_topics([NewTopic("t", 2, 1)])["t"].result(10)
            producer = Producer(settings)
            for i in range(105):
                producer.produce("t", b"x" * 1000, partition=0 if i < 100 else 1)
            if producer.flush(10):
                raise AssertionError("not everything was confirmed")
            consumer = Consumer(settings | {"group.id": GROUP, "enable.auto.commit": False})
            consumer.commit(offsets=[TopicPartition("t", 0, 40)], asynchronous=False)
            start = TopicPartition("t", 0, 30)
            admin.delete_records([start], request_timeout=10)[start].result()

            values = read_page(broker)
            expect(values, offsets | {
                'broker_requests_total{type="OFFSET_COMMIT"}': 1,
                'broker_requests_total{type="CREATE_TOPICS"}': 1,
            })
            if not 100_000 < values['broker_partition_bytes{topic="t",partition="0"}'] < 110_000:
                raise AssertionError("wrong size")
            if not 105_000 < values['broker_received_bytes_total{type="PRODUCE"}'] < 120_000:
                raise AssertionError("wrong number of received bytes")
            if not values["broker_connections"] >= 3 or not values['broker_request_seconds_total{type="PRODUCE"}'] > 0:
                raise AssertionError("connections or times are missing")
            consumer.close()
        with Broker(data_dir, "--metrics.port=0") as broker:
            expect(read_page(broker), offsets | {"broker_connections": 0, 'broker_requests_total{type="PRODUCE"}': 0})
    print("OK: the numbers match what the clients did, also after a restart")


if __name__ == "__main__":
    main()
