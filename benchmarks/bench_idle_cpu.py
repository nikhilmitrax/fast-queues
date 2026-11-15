"""Measure CPU used by a consumer blocked in `get(timeout=...)` on an empty queue.

The child repeatedly calls `queue.get(timeout=TIMEOUT)` and swallows `queue.Empty`
for DURATION seconds; the parent reports the child's user+system CPU time as a
percentage of one core.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import queue as stdlib_queue
import resource
import sys
import time
from pathlib import Path
from typing import Any

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from benchmarks._common import detect_cpu_brand, detect_os_kernel  # noqa: E402
from fast_multiprocessing import (  # noqa: E402
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SpscQueue,
    build_profile,
)


def _idle_consumer(q: Any, duration: float, timeout: float, conn: Any) -> None:
    # Prime one timed-out get() before measuring so initial allocations/setup stay outside.
    try:
        q.get(timeout=min(timeout, 0.01))
    except stdlib_queue.Empty:
        pass
    usage0 = resource.getrusage(resource.RUSAGE_SELF)
    wall0 = time.perf_counter()
    deadline = time.monotonic() + duration
    while time.monotonic() < deadline:
        try:
            q.get(timeout=timeout)
        except stdlib_queue.Empty:
            pass
    usage1 = resource.getrusage(resource.RUSAGE_SELF)
    cpu = (usage1.ru_utime - usage0.ru_utime) + (usage1.ru_stime - usage0.ru_stime)
    conn.send((cpu, time.perf_counter() - wall0))
    conn.close()


def _measure(label: str, make: Any, duration: float, timeout: float) -> dict[str, Any]:
    ctx = mp.get_context("spawn")
    parent_conn, child_conn = ctx.Pipe(duplex=False)
    q = make()
    try:
        child = ctx.Process(target=_idle_consumer, args=(q, duration, timeout, child_conn))
        child.start()
        child_conn.close()
        cpu, wall = parent_conn.recv()
        child.join()
        if child.exitcode != 0:
            raise RuntimeError(f"idle consumer for {label} exited with {child.exitcode}")
    finally:
        parent_conn.close()
        cancel_join = getattr(q, "cancel_join_thread", None)
        if cancel_join is not None:
            cancel_join()
        close = getattr(q, "close", None)
        if close is not None:
            close()

    return {
        "queue": label,
        "duration_s": duration,
        "get_timeout_s": timeout,
        "wall_s": wall,
        "child_cpu_s": cpu,
        "cpu_percent_of_one_core": 100.0 * cpu / max(wall, 1e-9),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=3.0)
    parser.add_argument("--timeout", type=float, default=0.5)
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    ctx = mp.get_context("spawn")
    makers = (
        ("fast_multiprocessing.Queue", lambda: Queue(capacity=1024, slot_size=64)),
        ("fast_multiprocessing.FixedQueue", lambda: FixedQueue(capacity=1024, record_size=64)),
        ("fast_multiprocessing.SpscQueue", lambda: SpscQueue(capacity=1024, slot_size=64)),
        (
            "fast_multiprocessing.FixedSpscQueue",
            lambda: FixedSpscQueue(capacity=1024, record_size=64),
        ),
        (
            "fast_multiprocessing.ObjectQueue (spsc=True)",
            lambda: ObjectQueue(capacity=1024, slot_size=512, spsc=True),
        ),
        ("multiprocessing.Queue", lambda: ctx.Queue(maxsize=1024)),
    )
    cpu_brand = detect_cpu_brand()
    os_kernel = detect_os_kernel()
    records = []
    for label, make in makers:
        rec = _measure(label, make, args.duration, args.timeout)
        rec.update(
            {
                "cpu_brand": cpu_brand,
                "os_kernel": os_kernel,
                "python_version": platform.python_version(),
                "platform": platform.platform(),
                "machine": platform.machine(),
                "fast_multiprocessing_build_profile": build_profile(),
            }
        )
        records.append(rec)
    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return
    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    for r in records:
        print(f"{r['queue']:44} {r['cpu_percent_of_one_core']:6.2f}% CPU over {r['wall_s']:.1f}s")


if __name__ == "__main__":
    main()
