"""Worker-failure scenarios for CoverageCounter, run in a separate process by the tests.

    python -m tests.coverage_scenarios SCENARIO LIMIT_SECONDS

prints one JSON line and exits 0 if collect() and the shutdown both return. A hang
shows up as a timeout of the calling test (multiprocessing hangs cannot be
interrupted reliably inside the test process itself).
"""

import json
import os
import signal
import sys
import time

from src.archive import CoverageCounter


def quick():
    return "quick", 0, 0.0


def sleep_forever():
    time.sleep(3600)


def _add(counter, name, fn):
    counter.pending.append((name, counter.pool.apply_async(fn, ())))


def main(scenario: str, limit_s: float) -> None:
    counter = CoverageCounter(workers=2, wait_minutes=limit_s / 60)
    if scenario == "killed_idle":
        # Both workers exist and are idle (waiting for work) when they are killed. One idle worker
        # holds the task-queue lock while it waits; killing both makes sure the holder dies
        first = [counter.pool.apply_async(quick, ()) for _ in range(4)]
        for r in first:
            r.get(timeout=60)
        time.sleep(1)
        for proc in list(counter.pool._pool):
            os.kill(proc.pid, signal.SIGKILL)
        time.sleep(1)
        _add(counter, "after_kill", quick)
    elif scenario == "killed_busy":
        _add(counter, "busy_1", sleep_forever)
        _add(counter, "busy_2", sleep_forever)
        time.sleep(3)   # both workers are now inside sleep_forever
        os.kill(counter.pool._pool[0].pid, signal.SIGKILL)
        time.sleep(1)
    elif scenario == "running_at_limit":
        _add(counter, "quick", quick)
        _add(counter, "slow", sleep_forever)
        time.sleep(2)
    else:
        sys.exit(f"unknown scenario {scenario}")
    start = time.monotonic()
    values, summary = counter.collect(verbose=False)
    collect_s = time.monotonic() - start
    stop = getattr(counter, "stop", None) or counter.pool.terminate   # the build's final cleanup
    stop()
    print(json.dumps({"scenario": scenario, "collect_seconds": round(collect_s, 1),
                      "values": values, "summary": summary}), flush=True)


if __name__ == "__main__":
    main(sys.argv[1], float(sys.argv[2]))
