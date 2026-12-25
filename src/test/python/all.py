"""Runs all checks in this directory, a few at a time, and shows one line for each.

Usage: python src/test/python/all.py   (after `mvn verify`, takes about two minutes)
"""

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
NOT_CHECKS = {"all.py", "broker_process.py"}
ARGUMENTS = {"crash.py": ["20"]}  # rounds; the default takes many minutes
AT_ONCE = 4  # more would make slow computers miss the time limits of the checks
TIMEOUT_SECONDS = 300


def run(check):
    try:
        result = subprocess.run([sys.executable, str(check), *ARGUMENTS.get(check.name, [])], timeout=TIMEOUT_SECONDS,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
    except subprocess.TimeoutExpired:
        print(f"FAILED {check.name}: not finished after {TIMEOUT_SECONDS} s", flush=True)
        return False
    if result.returncode != 0:
        print(f"FAILED {check.name}:\n{result.stdout}", flush=True)
        return False
    print(f"{check.name}: {result.stdout.strip().splitlines()[-1]}", flush=True)
    return True


def main():
    checks = sorted(path for path in HERE.glob("*.py") if path.name not in NOT_CHECKS)
    with ThreadPoolExecutor(AT_ONCE) as executor:
        passed = list(executor.map(run, checks))
    print(f"{sum(passed)} of {len(checks)} checks passed")
    sys.exit(0 if all(passed) else 1)


if __name__ == "__main__":
    main()
