"""Starts target/broker.jar for the checks in this directory. Uses JAVA_HOME if it is set."""

import functools
import os
import pathlib
import re
import subprocess
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]


@functools.cache
def _java():
    """On Windows, `java` can be a launcher that starts another process. Killing it would leave the broker running."""
    home = os.environ.get("JAVA_HOME")
    if not home:
        settings = subprocess.run(["java", "-XshowSettings:properties", "-version"], capture_output=True, text=True)
        home = re.search(r"java\.home = (.+)", settings.stderr)[1].strip()
    return os.path.join(home, "bin", "java")


def _command(data_dir, arguments, heap=None):
    java = _java()
    options = [f"-Xmx{heap}"] if heap else []
    return [java, *options, "-jar", str(ROOT / "target" / "broker.jar"), "--listen.port=0", f"--data.dir={data_dir}",
            *arguments]


def kill_during_startup(data_dir, seconds, *arguments):
    """Starts a broker and kills it after the given time, whether or not it is ready."""
    process = subprocess.Popen(_command(data_dir, arguments), stderr=subprocess.DEVNULL)
    time.sleep(seconds)
    process.kill()
    process.wait()


class Broker:
    """A broker process on a free port. Use it in a `with` block, which kills it at the end."""

    def __init__(self, data_dir, *arguments, heap=None):
        self.process = subprocess.Popen(_command(data_dir, arguments, heap), stderr=subprocess.PIPE, text=True)
        self.log = []
        for line in self.process.stderr:
            self.log.append(line.rstrip())
            match = re.search(r"Listening on (\S+)", line)
            if match:
                self.address = match[1]
                break
        else:
            raise RuntimeError("The broker did not start:\n" + "\n".join(self.log))
        # Keep reading, or the broker would block once the pipe is full.
        threading.Thread(target=self._read_log, daemon=True).start()

    def _read_log(self):
        for line in self.process.stderr:
            self.log.append(line.rstrip())

    def kill(self):
        self.process.kill()
        self.process.wait()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.kill()
