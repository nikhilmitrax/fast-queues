from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from benchmarks._common import (  # noqa: E402
    apply_worker_affinity,
    calibrate_and_run,
    default_warmup_messages,
    detect_cpu_brand,
    detect_os_kernel,
    parse_pin_cpus,
    resolve_duration_and_messages,
    run_timed_workers,
)
from benchmarks.bench_queues import _producer  # noqa: E402
from fast_multiprocessing import FixedQueue, FixedSpscQueue, Queue, SpscQueue  # noqa: E402
from fast_multiprocessing import build_profile as fast_build_profile  # noqa: E402


@dataclass
class GetIntoBenchResult:
    queue: str
    receive_mode: str
    payload_size: int
    messages: int
    warmup_messages: int
    capacity: int
    slot_size: int
    seconds: float
    messages_per_second: float
    ns_per_message: float
    mib_per_second: float
    gib_per_second: float
    pinned_cpus: list[int] | None
    cpu_brand: str
    os_kernel: str
    python_version: str
    platform: str
    machine: str
    start_method: str
    fast_multiprocessing_build_profile: str


QUEUE_FACTORIES = {
    "queue": [
        ("fast_multiprocessing.Queue", lambda capacity, slot_size, payload_size: Queue(capacity, slot_size))
    ],
    "spsc": [
        (
            "fast_multiprocessing.SpscQueue",
            lambda capacity, slot_size, payload_size: SpscQueue(capacity, slot_size),
        )
    ],
    "fixed-queue": [
        (
            "fast_multiprocessing.FixedQueue",
            lambda capacity, slot_size, payload_size: FixedQueue(capacity, payload_size),
        )
    ],
    "fixed-spsc": [
        (
            "fast_multiprocessing.FixedSpscQueue",
            lambda capacity, slot_size, payload_size: FixedSpscQueue(capacity, payload_size),
        )
    ],
    "all": [
        ("fast_multiprocessing.Queue", lambda capacity, slot_size, payload_size: Queue(capacity, slot_size)),
        (
            "fast_multiprocessing.SpscQueue",
            lambda capacity, slot_size, payload_size: SpscQueue(capacity, slot_size),
        ),
        (
            "fast_multiprocessing.FixedQueue",
            lambda capacity, slot_size, payload_size: FixedQueue(capacity, payload_size),
        ),
        (
            "fast_multiprocessing.FixedSpscQueue",
            lambda capacity, slot_size, payload_size: FixedSpscQueue(capacity, payload_size),
        ),
    ],
}


def _queue_factories_for_selection(queue_selection: str):
    try:
        return QUEUE_FACTORIES[queue_selection]
    except KeyError as exc:
        raise ValueError(f"unknown queue {queue_selection}") from exc


def _queue_slot_size(q: Any, requested_slot_size: int) -> int:
    slot_size = getattr(q, "slot_size", requested_slot_size)
    if callable(slot_size):
        slot_size = slot_size()
    return int(slot_size)


def _bytes_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    for _ in range(warmup_count):
        q.get()
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        q.get()
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _get_into_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    slot_size: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buffer = bytearray(slot_size)
    for _ in range(warmup_count):
        q.get_into(buffer)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        q.get_into(buffer)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _get_into_memoryview_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    slot_size: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buffer = bytearray(slot_size)
    view = memoryview(buffer)
    for _ in range(warmup_count):
        q.get_into(view)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        q.get_into(view)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _claim_get_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    for _ in range(warmup_count):
        with q.claim_get() as slot:
            _ = len(slot)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        with q.claim_get() as slot:
            _ = len(slot)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _run_once(
    queue_factory: Any,
    receive_mode: str,
    timed_total: int,
    payload_size: int,
    capacity: int,
    slot_size: int,
    explicit_warmup: int | None,
    pinned_cpus: list[int] | None,
) -> tuple[float, int, int]:
    warmup_total = default_warmup_messages(timed_total, capacity, 1, explicit_warmup)
    ctx = mp.get_context("spawn")
    q = queue_factory(capacity, slot_size, payload_size)
    actual_slot_size = _queue_slot_size(q, slot_size)
    payload = b"x" * payload_size
    barrier = ctx.Barrier(2, timeout=120.0)
    timing_q = ctx.SimpleQueue()

    if receive_mode == "bytes":
        consumer = ctx.Process(
            target=_bytes_consumer,
            args=(q, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 1),
        )
    elif receive_mode == "get_into":
        consumer = ctx.Process(
            target=_get_into_consumer,
            args=(q, warmup_total, timed_total, actual_slot_size, barrier, timing_q, pinned_cpus, 1),
        )
    elif receive_mode == "get_into_memoryview":
        consumer = ctx.Process(
            target=_get_into_memoryview_consumer,
            args=(q, warmup_total, timed_total, actual_slot_size, barrier, timing_q, pinned_cpus, 1),
        )
    elif receive_mode == "claim_get":
        consumer = ctx.Process(
            target=_claim_get_consumer,
            args=(q, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 1),
        )
    else:
        raise ValueError(f"unknown receive_mode {receive_mode}")

    producer = ctx.Process(
        target=_producer,
        args=(q, payload, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 0),
    )

    try:
        seconds = run_timed_workers([consumer, producer], timing_q)
    finally:
        q.close()

    return seconds, warmup_total, actual_slot_size


def _bench_mode(
    queue_name: str,
    queue_factory: Any,
    receive_mode: str,
    explicit_messages: int | None,
    payload_size: int,
    capacity: int,
    slot_size: int,
    *,
    min_duration: float = 0.0,
    explicit_warmup: int | None = None,
    pinned_cpus: list[int] | None = None,
) -> GetIntoBenchResult:
    def run_once(count: int) -> dict[str, Any]:
        seconds, warmup_total, actual_slot_size = _run_once(
            queue_factory=queue_factory,
            receive_mode=receive_mode,
            timed_total=count,
            payload_size=payload_size,
            capacity=capacity,
            slot_size=slot_size,
            explicit_warmup=explicit_warmup,
            pinned_cpus=pinned_cpus,
        )
        return {
            "seconds": seconds,
            "warmup_messages": warmup_total,
            "slot_size": actual_slot_size,
        }

    messages, run_info = calibrate_and_run(
        run_once,
        explicit_messages=explicit_messages,
        min_duration=min_duration,
        quantum=1,
        payload_size=payload_size,
    )
    seconds = float(run_info["seconds"])
    warmup_messages = int(run_info["warmup_messages"])
    actual_slot_size = int(run_info["slot_size"])
    mib = (messages * payload_size) / (1024 * 1024)
    gib = (messages * payload_size) / (1024 * 1024 * 1024)
    return GetIntoBenchResult(
        queue=queue_name,
        receive_mode=receive_mode,
        payload_size=payload_size,
        messages=messages,
        warmup_messages=warmup_messages,
        capacity=capacity,
        slot_size=actual_slot_size,
        seconds=seconds,
        messages_per_second=messages / seconds,
        ns_per_message=(seconds * 1e9) / messages,
        mib_per_second=mib / seconds,
        gib_per_second=gib / seconds,
        pinned_cpus=pinned_cpus,
        cpu_brand=detect_cpu_brand(),
        os_kernel=detect_os_kernel(),
        python_version=sys.version.split()[0],
        platform=platform.platform(),
        machine=platform.machine(),
        start_method="spawn",
        fast_multiprocessing_build_profile=fast_build_profile(),
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=None)
    parser.add_argument("--min-duration", type=float, default=None)
    parser.add_argument("--warmup-messages", type=int, default=None)
    parser.add_argument("--pin-cpus", type=str, default=None)
    parser.add_argument("--payload-size", type=int, default=65_536)
    parser.add_argument("--capacity", type=int, default=256)
    parser.add_argument("--slot-size", type=int, default=65_536)
    parser.add_argument(
        "--queue",
        choices=["all", "queue", "spsc", "fixed-queue", "fixed-spsc"],
        default="all",
    )
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    explicit_messages, min_duration = resolve_duration_and_messages(
        args.messages,
        args.min_duration,
        default_min_duration=1.0,
    )
    pinned_cpus = parse_pin_cpus(args.pin_cpus)

    queue_factories = _queue_factories_for_selection(args.queue)
    receive_modes = ("bytes", "get_into", "get_into_memoryview", "claim_get")
    records = [
        asdict(
            _bench_mode(
                queue_name,
                queue_factory,
                mode,
                explicit_messages,
                args.payload_size,
                args.capacity,
                args.slot_size,
                min_duration=min_duration,
                explicit_warmup=args.warmup_messages,
                pinned_cpus=pinned_cpus,
            )
        )
        for queue_name, queue_factory in queue_factories
        for mode in receive_modes
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'queue':34} {'receive_mode':20} {'msgs/s':>13} "
        f"{'ns/msg':>10} {'GiB/s':>8} {'seconds':>10}"
    )
    for record in records:
        print(
            f"{record['queue']:34} "
            f"{record['receive_mode']:20} "
            f"{record['messages_per_second']:13.0f} "
            f"{record['ns_per_message']:10.1f} "
            f"{record['gib_per_second']:8.3f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
