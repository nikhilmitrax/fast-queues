from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable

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
from fast_multiprocessing import FixedSpscQueue  # noqa: E402
from fast_multiprocessing import build_profile as fast_build_profile  # noqa: E402


@dataclass
class PayloadSweepResult:
    queue: str
    mode: str
    payload_size: int
    capacity: int
    slot_size: int
    messages: int
    warmup_messages: int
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


def _capacity_for_payload(payload_size: int) -> int:
    if payload_size <= 1024:
        return 4096
    if payload_size <= 4096:
        return 2048
    if payload_size <= 65_536:
        return 256
    raw = max(16, (32 * 1024 * 1024) // payload_size)
    return 1 << (raw.bit_length() - 1)


def _stamp_payload(buf: bytearray | memoryview, value: int) -> None:
    if len(buf) >= 8:
        buf[:8] = value.to_bytes(8, "little")
    elif len(buf) > 0:
        buf[0] = value & 0xFF


def _read_stamp(buf: bytearray | memoryview | bytes) -> int:
    if len(buf) >= 8:
        return int.from_bytes(buf[:8], "little")
    if len(buf) > 0:
        return int(buf[0])
    return 0


def _bytes_producer(
    q: Any,
    payload: bytes,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    for _ in range(warmup_count):
        q.put(payload)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        q.put(payload)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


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


def _reusable_producer(
    q: Any,
    payload_size: int,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buf = bytearray(b"x" * payload_size)
    for idx in range(warmup_count):
        _stamp_payload(buf, idx)
        q.put(buf)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for idx in range(timed_count):
        _stamp_payload(buf, idx)
        q.put(buf)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _reusable_consumer(
    q: Any,
    payload_size: int,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buf = bytearray(payload_size)
    mv = memoryview(buf)
    sink = 0
    for _ in range(warmup_count):
        q.get_into(mv)
        sink ^= _read_stamp(mv)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        q.get_into(mv)
        sink ^= _read_stamp(mv)
    finished_ns = time.perf_counter_ns()
    if sink == -1:
        print(sink)
    timing_q.put((started_ns, finished_ns))


def _claim_producer(
    q: Any,
    payload_size: int,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    for idx in range(warmup_count):
        with q.claim_put(payload_size) as dst:
            _stamp_payload(dst, idx)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for idx in range(timed_count):
        with q.claim_put(payload_size) as dst:
            _stamp_payload(dst, idx)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _claim_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    sink = 0
    for _ in range(warmup_count):
        with q.claim_get() as src:
            sink ^= _read_stamp(src)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        with q.claim_get() as src:
            sink ^= _read_stamp(src)
    finished_ns = time.perf_counter_ns()
    if sink == -1:
        print(sink)
    timing_q.put((started_ns, finished_ns))


def _run_once(
    ctx: Any,
    queue_factory: Callable[[], object],
    mode: str,
    payload_size: int,
    capacity: int,
    timed_total: int,
    explicit_warmup: int | None,
    pinned_cpus: list[int] | None,
) -> tuple[float, int]:
    warmup_total = default_warmup_messages(timed_total, capacity, 1, explicit_warmup)
    q = queue_factory()
    barrier = ctx.Barrier(2, timeout=120.0)
    timing_q = ctx.SimpleQueue()

    if mode == "bytes_copy":
        payload = b"x" * payload_size
        consumer = ctx.Process(
            target=_bytes_consumer,
            args=(q, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 1),
        )
        producer = ctx.Process(
            target=_bytes_producer,
            args=(q, payload, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 0),
        )
    elif mode == "reusable_buffer":
        consumer = ctx.Process(
            target=_reusable_consumer,
            args=(q, payload_size, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 1),
        )
        producer = ctx.Process(
            target=_reusable_producer,
            args=(q, payload_size, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 0),
        )
    elif mode == "zero_copy_claim":
        consumer = ctx.Process(
            target=_claim_consumer,
            args=(q, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 1),
        )
        producer = ctx.Process(
            target=_claim_producer,
            args=(q, payload_size, warmup_total, timed_total, barrier, timing_q, pinned_cpus, 0),
        )
    else:
        raise ValueError(f"unknown mode {mode}")

    try:
        seconds = run_timed_workers([consumer, producer], timing_q)
    finally:
        close = getattr(q, "close", None)
        if close is not None:
            close()

    return seconds, warmup_total


def _bench_entry(
    queue_name: str,
    queue_factory: Callable[[], object],
    mode: str,
    payload_size: int,
    capacity: int,
    explicit_messages: int | None,
    min_duration: float,
    explicit_warmup: int | None,
    pinned_cpus: list[int] | None,
    start_method: str,
) -> PayloadSweepResult:
    ctx = mp.get_context(start_method)

    def run_once(count: int) -> dict[str, Any]:
        seconds, warmup_total = _run_once(
            ctx=ctx,
            queue_factory=queue_factory,
            mode=mode,
            payload_size=payload_size,
            capacity=capacity,
            timed_total=count,
            explicit_warmup=explicit_warmup,
            pinned_cpus=pinned_cpus,
        )
        return {"seconds": seconds, "warmup_messages": warmup_total}

    messages, run_info = calibrate_and_run(
        run_once,
        explicit_messages=explicit_messages,
        min_duration=min_duration,
        quantum=1,
        payload_size=payload_size,
    )
    seconds = float(run_info["seconds"])
    warmup_messages = int(run_info["warmup_messages"])
    mib = (messages * payload_size) / (1024 * 1024)
    gib = (messages * payload_size) / (1024 * 1024 * 1024)
    return PayloadSweepResult(
        queue=queue_name,
        mode=mode,
        payload_size=payload_size,
        capacity=capacity,
        slot_size=payload_size,
        messages=messages,
        warmup_messages=warmup_messages,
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
        start_method=start_method,
        fast_multiprocessing_build_profile=fast_build_profile(),
    )


def _parse_payload_sizes(spec: str) -> list[int]:
    out: list[int] = []
    for part in spec.split(","):
        token = part.strip()
        if not token:
            continue
        val = int(token)
        if val <= 0:
            raise ValueError(f"payload sizes must be positive, got {val}")
        out.append(val)
    if not out:
        raise ValueError("--payload-sizes must contain at least one size")
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--payload-sizes", default="64,1024,65536,1048576")
    parser.add_argument("--messages", type=int, default=None)
    parser.add_argument("--min-duration", type=float, default=None)
    parser.add_argument("--warmup-messages", type=int, default=None)
    parser.add_argument("--pin-cpus", type=str, default=None)
    parser.add_argument(
        "--start-method",
        choices=["spawn", "fork", "forkserver"],
        default="spawn",
    )
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    if args.start_method not in mp.get_all_start_methods():
        raise SystemExit(f"start method {args.start_method!r} is not supported on this platform")

    payload_sizes = _parse_payload_sizes(args.payload_sizes)
    explicit_messages, min_duration = resolve_duration_and_messages(
        args.messages,
        args.min_duration,
        default_min_duration=1.0,
    )
    pinned_cpus = parse_pin_cpus(args.pin_cpus)
    ctx = mp.get_context(args.start_method)

    records: list[dict[str, Any]] = []
    for payload_size in payload_sizes:
        capacity = _capacity_for_payload(payload_size)
        entries: list[tuple[str, Callable[[], object], str]] = [
            ("multiprocessing.Queue", lambda c=capacity: ctx.Queue(maxsize=c), "bytes_copy"),
            ("multiprocessing.SimpleQueue", lambda: ctx.SimpleQueue(), "bytes_copy"),
            (
                "fast_multiprocessing.FixedSpscQueue",
                lambda c=capacity, sz=payload_size: FixedSpscQueue(capacity=c, record_size=sz),
                "bytes_copy",
            ),
            (
                "fast_multiprocessing.FixedSpscQueue",
                lambda c=capacity, sz=payload_size: FixedSpscQueue(capacity=c, record_size=sz),
                "reusable_buffer",
            ),
            (
                "fast_multiprocessing.FixedSpscQueue",
                lambda c=capacity, sz=payload_size: FixedSpscQueue(capacity=c, record_size=sz),
                "zero_copy_claim",
            ),
        ]
        for queue_name, factory, mode in entries:
            records.append(
                asdict(
                    _bench_entry(
                        queue_name,
                        factory,
                        mode,
                        payload_size,
                        capacity,
                        explicit_messages,
                        min_duration,
                        args.warmup_messages,
                        pinned_cpus,
                        args.start_method,
                    )
                )
            )

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'payload':>10} {'queue':38} {'mode':16} {'msgs/s':>13} "
        f"{'ns/msg':>10} {'GiB/s':>8} {'seconds':>9}"
    )
    for record in records:
        print(
            f"{record['payload_size']:10} "
            f"{record['queue']:38} "
            f"{record['mode']:16} "
            f"{record['messages_per_second']:13.0f} "
            f"{record['ns_per_message']:10.1f} "
            f"{record['gib_per_second']:8.3f} "
            f"{record['seconds']:9.4f}"
        )


if __name__ == "__main__":
    main()

