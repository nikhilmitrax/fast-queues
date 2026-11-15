from __future__ import annotations

import argparse
import array
import json
import math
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
    load_torch_info,
    parse_pin_cpus,
    resolve_duration_and_messages,
    run_timed_workers,
    validate_topology_counts,
)
from fast_multiprocessing import FixedQueue, FixedSpscQueue, Queue, SpscQueue  # noqa: E402
from fast_multiprocessing import build_profile as fast_build_profile  # noqa: E402

ALL_MODES = (
    "single",
    "many",
    "many_into",
    "many_into_lengths",
    "packed",
    "packed_unchecked",
    "packed_lengths",
    "packed_buffer",
)


@dataclass
class BatchBenchResult:
    queue: str
    mode: str
    topology: str
    payload_size: int
    messages: int
    warmup_messages: int
    producers: int
    consumers: int
    batch_size: int
    capacity: int
    slot_size: int
    producer_claim_limit: int | None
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


def _single_producer(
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


def _single_consumer(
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


def _many_producer(
    q: Any,
    payload: bytes,
    warmup_count: int,
    timed_count: int,
    batch_size: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    batch = [payload] * batch_size

    def _send(remaining: int) -> None:
        while remaining:
            n = min(batch_size, remaining)
            sent = q.put_many(batch if n == batch_size else batch[:n])
            remaining -= sent

    _send(warmup_count)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    _send(timed_count)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _packed_bytes_producer(
    q: Any,
    payload: bytes,
    warmup_count: int,
    timed_count: int,
    batch_size: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buffer = payload * batch_size
    stride = len(payload)

    def _send(remaining: int) -> None:
        while remaining:
            n = min(batch_size, remaining)
            sent = q.put_batch(buffer, n, stride=stride)
            remaining -= sent

    _send(warmup_count)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    _send(timed_count)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _packed_buffer_producer(
    q: Any,
    payload: bytes,
    warmup_count: int,
    timed_count: int,
    batch_size: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buffer = bytearray(payload * batch_size)
    stride = len(payload)

    def _send(remaining: int) -> None:
        while remaining:
            n = min(batch_size, remaining)
            sent = q.put_batch(buffer, n, stride=stride)
            remaining -= sent

    _send(warmup_count)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    _send(timed_count)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _many_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    batch_size: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)

    def _recv(remaining: int) -> None:
        while remaining:
            messages = q.get_many(min(batch_size, remaining))
            remaining -= len(messages)

    _recv(warmup_count)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    _recv(timed_count)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _batch_into_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    batch_size: int,
    stride: int,
    check: bool,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buffer = bytearray(batch_size * stride)

    def _recv(remaining: int) -> None:
        while remaining:
            copied = q.get_batch_into(
                buffer,
                min(batch_size, remaining),
                stride=stride,
                check=check,
            )
            remaining -= copied

    _recv(warmup_count)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    _recv(timed_count)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _batch_into_lengths_consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    batch_size: int,
    stride: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    buffer = bytearray(batch_size * stride)
    lengths = array.array("Q", [0]) * batch_size

    def _recv(remaining: int) -> None:
        while remaining:
            copied = q.get_batch_into(
                buffer,
                min(batch_size, remaining),
                stride=stride,
                lengths=lengths,
            )
            remaining -= copied

    _recv(warmup_count)
    barrier.wait()
    started_ns = time.perf_counter_ns()
    _recv(timed_count)
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))


def _queue_factories_for_selection(queue_selection: str, topology: str):
    all_factories = [
        (
            "fast_multiprocessing.Queue",
            lambda capacity, slot_size, payload_size, producer_claim_limit: Queue(
                capacity=capacity,
                slot_size=slot_size,
                producer_claim_limit=producer_claim_limit,
            ),
            True,
        ),
        (
            "fast_multiprocessing.SpscQueue",
            lambda capacity, slot_size, payload_size, producer_claim_limit: SpscQueue(
                capacity=capacity,
                slot_size=slot_size,
            ),
            False,
        ),
        (
            "fast_multiprocessing.FixedQueue",
            lambda capacity, slot_size, payload_size, producer_claim_limit: FixedQueue(
                capacity=capacity,
                record_size=payload_size,
                producer_claim_limit=producer_claim_limit,
            ),
            True,
        ),
        (
            "fast_multiprocessing.FixedSpscQueue",
            lambda capacity, slot_size, payload_size, producer_claim_limit: FixedSpscQueue(
                capacity=capacity,
                record_size=payload_size,
            ),
            False,
        ),
    ]
    factories_by_selection = {
        "queue": [all_factories[0]],
        "spsc": [all_factories[1]],
        "fixed-queue": [all_factories[2]],
        "fixed-spsc": [all_factories[3]],
    }

    if topology != "spsc" and queue_selection in {"spsc", "fixed-spsc"}:
        raise ValueError("topology is only supported for queue and fixed-queue")
    if queue_selection == "all":
        if topology == "spsc":
            return all_factories
        return [
            factory
            for factory in all_factories
            if factory[0]
            in {
                "fast_multiprocessing.Queue",
                "fast_multiprocessing.FixedQueue",
            }
        ]
    try:
        return factories_by_selection[queue_selection]
    except KeyError as exc:
        raise ValueError(f"unknown queue {queue_selection}") from exc


def _run_batch_once(
    queue_factory: Any,
    mode: str,
    topology: str,
    timed_total: int,
    payload_size: int,
    batch_size: int,
    capacity: int,
    slot_size: int,
    producer_claim_limit: int | None,
    explicit_warmup: int | None,
    pinned_cpus: list[int] | None,
) -> tuple[float, int, int]:
    producers, consumers = validate_topology_counts(topology)
    if timed_total % producers != 0 or timed_total % consumers != 0:
        raise ValueError("messages must divide evenly across producers and consumers")

    base_quantum = math.lcm(producers, consumers)
    warmup_total = default_warmup_messages(timed_total, capacity, base_quantum, explicit_warmup)
    warmup_per_producer = warmup_total // producers
    warmup_per_consumer = warmup_total // consumers
    timed_per_producer = timed_total // producers
    timed_per_consumer = timed_total // consumers

    ctx = mp.get_context("spawn")
    q = queue_factory(capacity, slot_size, payload_size, producer_claim_limit)
    actual_slot_size = int(getattr(q, "slot_size", slot_size))
    payload = b"x" * payload_size
    barrier = ctx.Barrier(producers + consumers, timeout=120.0)
    timing_q = ctx.SimpleQueue()

    def make_specs():
        if mode == "single":
            return (
                _single_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _single_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        if mode == "many":
            return (
                _many_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _many_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        if mode == "many_into":
            return (
                _many_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _batch_into_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    batch_size,
                    actual_slot_size,
                    True,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        if mode == "many_into_lengths":
            return (
                _many_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _batch_into_lengths_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    batch_size,
                    actual_slot_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        if mode == "packed":
            return (
                _packed_bytes_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _batch_into_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    batch_size,
                    payload_size,
                    True,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        if mode == "packed_unchecked":
            return (
                _packed_bytes_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _batch_into_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    batch_size,
                    payload_size,
                    False,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        if mode == "packed_lengths":
            return (
                _packed_bytes_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _batch_into_lengths_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    batch_size,
                    payload_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        if mode == "packed_buffer":
            return (
                _packed_buffer_producer,
                lambda slot: (
                    q,
                    payload,
                    warmup_per_producer,
                    timed_per_producer,
                    batch_size,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
                _batch_into_consumer,
                lambda slot: (
                    q,
                    warmup_per_consumer,
                    timed_per_consumer,
                    batch_size,
                    payload_size,
                    True,
                    barrier,
                    timing_q,
                    pinned_cpus,
                    slot,
                ),
            )
        raise ValueError(f"unknown mode {mode}")

    p_target, p_args_fn, c_target, c_args_fn = make_specs()
    processes = [
        ctx.Process(target=c_target, args=c_args_fn(producers + idx)) for idx in range(consumers)
    ] + [ctx.Process(target=p_target, args=p_args_fn(idx)) for idx in range(producers)]

    try:
        seconds = run_timed_workers(processes, timing_q)
    finally:
        close = getattr(q, "close", None)
        if close is not None:
            close()

    return seconds, warmup_total, actual_slot_size


def _bench_mode(
    queue_name: str,
    queue_factory: Any,
    mode: str,
    topology: str,
    explicit_messages: int | None,
    payload_size: int,
    batch_size: int,
    capacity: int,
    slot_size: int,
    producer_claim_limit: int | None,
    *,
    min_duration: float = 0.0,
    explicit_warmup: int | None = None,
    pinned_cpus: list[int] | None = None,
) -> BatchBenchResult:
    producers, consumers = validate_topology_counts(topology)
    quantum = math.lcm(producers, consumers) * (1 if mode == "single" else batch_size)

    def run_once(count: int) -> dict[str, Any]:
        seconds, warmup_total, actual_slot_size = _run_batch_once(
            queue_factory=queue_factory,
            mode=mode,
            topology=topology,
            timed_total=count,
            payload_size=payload_size,
            batch_size=batch_size,
            capacity=capacity,
            slot_size=slot_size,
            producer_claim_limit=producer_claim_limit,
            explicit_warmup=explicit_warmup,
            pinned_cpus=pinned_cpus,
        )
        return {
            "seconds": seconds,
            "warmup_messages": warmup_total,
            "slot_size": actual_slot_size,
        }

    probe_cap = max(65_536, quantum * 4) if mode != "single" else 16_384
    messages, run_info = calibrate_and_run(
        run_once,
        explicit_messages=explicit_messages,
        min_duration=min_duration,
        quantum=quantum,
        payload_size=payload_size,
        default_probe_cap=probe_cap,
    )
    seconds = float(run_info["seconds"])
    warmup_messages = int(run_info["warmup_messages"])
    actual_slot_size = int(run_info["slot_size"])
    mib = (messages * payload_size) / (1024 * 1024)
    gib = (messages * payload_size) / (1024 * 1024 * 1024)
    return BatchBenchResult(
        queue=queue_name,
        mode=mode,
        topology=topology,
        payload_size=payload_size,
        messages=messages,
        warmup_messages=warmup_messages,
        producers=producers,
        consumers=consumers,
        batch_size=batch_size,
        capacity=capacity,
        slot_size=actual_slot_size,
        producer_claim_limit=producer_claim_limit,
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


def _bench_torch_baseline(
    topology: str,
    explicit_messages: int | None,
    payload_size: int,
    batch_size: int,
    capacity: int,
    slot_size: int,
    *,
    min_duration: float = 0.0,
    explicit_warmup: int | None = None,
    pinned_cpus: list[int] | None = None,
) -> BatchBenchResult | None:
    torch_queue, _torch_version = load_torch_info()
    if torch_queue is None:
        return None

    def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
        return torch_queue(maxsize=capacity)

    record = _bench_mode(
        "torch.multiprocessing.Queue",
        queue_factory,
        "single",
        topology,
        explicit_messages,
        payload_size,
        batch_size,
        capacity,
        slot_size,
        None,
        min_duration=min_duration,
        explicit_warmup=explicit_warmup,
        pinned_cpus=pinned_cpus,
    )
    record.mode = "single_reference"
    return record


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=None)
    parser.add_argument("--min-duration", type=float, default=None)
    parser.add_argument("--warmup-messages", type=int, default=None)
    parser.add_argument("--pin-cpus", type=str, default=None)
    parser.add_argument("--payload-size", type=int, default=64)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--slot-size", type=int)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--producer-claim-limit", type=int)
    parser.add_argument(
        "--queue",
        choices=["all", "queue", "spsc", "fixed-queue", "fixed-spsc"],
        default="all",
    )
    parser.add_argument("--topology", choices=["spsc", "mpsc", "mpmc"], default="spsc")
    parser.add_argument(
        "--mode",
        choices=["all", *ALL_MODES],
        default="all",
    )
    parser.add_argument("--json-only", action="store_true")
    parser.add_argument(
        "--include-torch-baseline",
        action="store_true",
        help="append a torch.multiprocessing.Queue single-message reference record when available",
    )
    args = parser.parse_args()

    if args.batch_size <= 0:
        raise ValueError("batch_size must be greater than 0")
    if args.producer_claim_limit is not None and args.producer_claim_limit <= 0:
        raise ValueError("producer_claim_limit must be greater than 0")
    if args.producer_claim_limit is not None and args.queue in {"spsc", "fixed-spsc"}:
        raise ValueError("producer_claim_limit is only supported for queue and fixed-queue")
    slot_size = args.slot_size if args.slot_size is not None else args.payload_size
    if slot_size < args.payload_size:
        raise ValueError("slot_size must be greater than or equal to payload_size")

    explicit_messages, min_duration = resolve_duration_and_messages(
        args.messages,
        args.min_duration,
        default_min_duration=1.0,
    )
    pinned_cpus = parse_pin_cpus(args.pin_cpus)

    queue_factories = _queue_factories_for_selection(args.queue, args.topology)
    modes = list(ALL_MODES) if args.mode == "all" else [args.mode]

    records = [
        asdict(
            _bench_mode(
                queue_name,
                queue_factory,
                mode,
                args.topology,
                explicit_messages,
                args.payload_size,
                args.batch_size,
                args.capacity,
                slot_size,
                args.producer_claim_limit if supports_claim_limit else None,
                min_duration=min_duration,
                explicit_warmup=args.warmup_messages,
                pinned_cpus=pinned_cpus,
            )
        )
        for queue_name, queue_factory, supports_claim_limit in queue_factories
        for mode in modes
    ]
    if args.include_torch_baseline:
        torch_record = _bench_torch_baseline(
            args.topology,
            explicit_messages,
            args.payload_size,
            args.batch_size,
            args.capacity,
            slot_size,
            min_duration=min_duration,
            explicit_warmup=args.warmup_messages,
            pinned_cpus=pinned_cpus,
        )
        if torch_record is not None:
            records.append(asdict(torch_record))

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'queue':34} {'mode':20} {'batch':>8} {'msgs/s':>14} "
        f"{'ns/msg':>10} {'GiB/s':>8} {'seconds':>10}"
    )
    for record in records:
        print(
            f"{record['queue']:34} "
            f"{record['mode']:20} "
            f"{record['batch_size']:8} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['ns_per_message']:10.2f} "
            f"{record['gib_per_second']:8.3f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
