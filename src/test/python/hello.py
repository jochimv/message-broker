"""Starts target/broker.jar and checks that a real client reads its version list.

Usage: python src/test/python/hello.py   (after `mvn verify`; uses JAVA_HOME if it is set)
"""

import logging
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time

from confluent_kafka.admin import AdminClient

ROOT = pathlib.Path(__file__).resolve().parents[3]
EXPECTED = {
    "Metadata (3) Versions 1..8",
    "ApiVersion (18) Versions 0..3",
}


class Lines(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


def start_broker():
    java = os.path.join(os.environ["JAVA_HOME"], "bin", "java") if "JAVA_HOME" in os.environ else "java"
    process = subprocess.Popen(
        [java, "-jar", str(ROOT / "target" / "broker.jar"), "--listen.port=0",
         "--data.dir=" + tempfile.mkdtemp(prefix="broker-")],
        stderr=subprocess.PIPE, text=True)
    for line in process.stderr:
        match = re.search(r"Listening on (\S+)", line)
        if match:
            return process, match[1]
    sys.exit("The broker did not start")


def main():
    broker, address = start_broker()
    try:
        captured = Lines()
        logger = logging.getLogger("client")
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        logger.addHandler(captured)
        client = AdminClient({"bootstrap.servers": address, "debug": "broker,feature,protocol"}, logger=logger)

        deadline = time.monotonic() + 10
        found = set()
        while found != EXPECTED and time.monotonic() < deadline:
            client.poll(0.1)
            found = {m[1] for line in captured.lines
                     if (m := re.search(r"ApiKey (\S+ \(\d+\) Versions \d+\.\.\d+)", line))}
        relevant = [l for l in captured.lines if "ApiVersion" in l or "ApiKey" in l]
        print("\n".join(relevant[:8]))
        if found != EXPECTED:
            sys.exit(f"FAILED: expected {EXPECTED}, the client read {found}")
        print("OK: the client connected and read the version list")
    finally:
        broker.kill()
        broker.wait()


if __name__ == "__main__":
    main()
