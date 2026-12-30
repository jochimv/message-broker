"""Checks that a real client connects and reads the version list.

Usage: python src/test/python/hello.py   (after `mvn verify`)
"""

import logging
import re
import sys
import tempfile
import time

from confluent_kafka.admin import AdminClient

from broker_process import Broker

EXPECTED = {
    "Produce (0) Versions 3..8",
    "Fetch (1) Versions 4..11",
    "ListOffsets (2) Versions 1..5",
    "Metadata (3) Versions 1..8",
    "OffsetCommit (8) Versions 2..7",
    "OffsetFetch (9) Versions 1..5",
    "FindCoordinator (10) Versions 0..2",
    "JoinGroup (11) Versions 0..5",
    "Heartbeat (12) Versions 0..3",
    "LeaveGroup (13) Versions 0..3",
    "SyncGroup (14) Versions 0..3",
    "DescribeGroups (15) Versions 0..4",
    "ListGroups (16) Versions 0..2",
    "SaslHandshake (17) Versions 1..1",
    "ApiVersion (18) Versions 0..3",
    "CreateTopics (19) Versions 2..4",
    "DeleteTopics (20) Versions 1..3",
    "DeleteRecords (21) Versions 0..1",
    "InitProducerId (22) Versions 0..1",
    "AddPartitionsToTxn (24) Versions 0..2",
    "AddOffsetsToTxn (25) Versions 0..2",
    "EndTxn (26) Versions 0..2",
    "TxnOffsetCommit (28) Versions 0..3",
    "DescribeConfigs (32) Versions 1..3",
    "DescribeLogDirs (35) Versions 2..4",
    "SaslAuthenticate (36) Versions 0..1",
    "CreatePartitions (37) Versions 0..1",
    "DeleteGroups (42) Versions 0..1",
    "IncrementalAlterConfigsRequest (44) Versions 0..0",
    "OffsetDeleteRequest (47) Versions 0..0",
    "DescribeTransactions (65) Versions 0..0",
    "ListTransactions (66) Versions 0..1",
}


class Lines(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


def main():
    with tempfile.TemporaryDirectory() as data_dir, Broker(data_dir) as broker:
        captured = Lines()
        logger = logging.getLogger("client")
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        logger.addHandler(captured)
        client = AdminClient(
            {"bootstrap.servers": broker.address, "debug": "broker,feature,protocol"}, logger=logger)

        deadline = time.monotonic() + 10
        found = set()
        while found != EXPECTED and time.monotonic() < deadline:
            client.poll(0.1)
            found = {m[1] for line in captured.lines
                     if (m := re.search(r"ApiKey (\S+ \(\d+\) Versions \d+\.\.\d+)", line))}
        if found != EXPECTED:
            sys.exit(f"FAILED: expected {EXPECTED}, the client read {found}")
        print("OK: the client connected and read the version list")


if __name__ == "__main__":
    main()
