from __future__ import annotations

import argparse
import json
import math
import multiprocessing as mp
import os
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
    OobPayload,
    apply_worker_affinity,
    calibrate_and_run,
    compute_latency_percentiles,
    default_warmup_messages,
    detect_cpu_brand,
    detect_os_kernel,
    load_torch_info,
    parse_pin_cpus,
    resolve_duration_and_messages,
    run_timed_workers,
    validate_topology_counts,
)
from fast_queues import FixedQueue as FastFixedQueue  # noqa: E402
from fast_queues import FixedSpscQueue as FastFixedSpscQueue  # noqa: E402
from fast_queues import ObjectQueue as FastObjectQueue  # noqa: E402
from fast_queues import Queue as FastQueue  # noqa: E402
from fast_queues import SpscQueue as FastSpscQueue  # noqa: E402
from fast_queues import TorchQueue as FastTorchQueue  # noqa: E402
from fast_queues import build_profile as fast_build_profile  # noqa: E402


def _require_torch():
    try:
        import torch  # type: ignore
    except ImportError as exc:
        raise SystemExit(
            "PyTorch ('torch') is required for tensor_* payload benchmarks"
        ) from exc
    return torch


@dataclass
class BenchResult:
    queue: str
    topology: str
    payload_kind: str
    payload_size: int
    messages: int
    warmup_messages: int
    producers: int
    consumers: int
    capacity: int
    slot_size: int
    seconds: float
    messages_per_second: float
    ns_per_message: float
    mib_per_second: float
    gib_per_second: float
    roundtrip_samples: int
    roundtrip_p50_us: float
    roundtrip_p99_us: float
    roundtrip_p999_us: float
    parked_idle_us: float
    parked_rtt_samples: int
    parked_rtt_p50_us: float
    parked_rtt_p99_us: float
    parked_rtt_p999_us: float
    pinned_cpus: list[int] | None
    cpu_brand: str
    os_kernel: str
    python_version: str
    platform: str
    machine: str
    start_method: str
    fast_queues_build_profile: str
    torch_available: bool
    torch_version: str | None


def _make_payload(payload_kind: str, payload_size: int) -> object:
    if payload_kind == "bytes":
        return b"x" * payload_size
    if payload_kind == "dict":
        return {
            "id": 42,
            "tag": "event",
            "values": [1, 2, 3, 4],
            "ok": True,
            "data": b"x" * payload_size,
        }
    if payload_kind == "oob":
        return OobPayload(
            {"id": 42, "tag": "frame", "shape": [payload_size]},
            bytearray(b"x" * payload_size),
        )
    if payload_kind in {"tensor_shared", "tensor_fresh"}:
        torch = _require_torch()
        tensor = torch.ones(payload_size, dtype=torch.uint8)
        if payload_kind == "tensor_shared":
            tensor.share_memory_()
        return tensor
    raise ValueError(f"unknown payload_kind {payload_kind}")


def _producer(
    q: Any,
    payload: object,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
    clone_per_send: bool = False,
    tensor_payload: bool = False,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    if clone_per_send:
        clone_fn = getattr(payload, "clone")
        for _ in range(warmup_count):
            q.put(clone_fn())
        barrier.wait()
        started_ns = time.perf_counter_ns()
        for _ in range(timed_count):
            q.put(clone_fn())
        finished_ns = time.perf_counter_ns()
    else:
        for _ in range(warmup_count):
            q.put(payload)
        barrier.wait()
        started_ns = time.perf_counter_ns()
        for _ in range(timed_count):
            q.put(payload)
        finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))
    if tensor_payload:
        # Tensor senders must stay alive until receivers detach their handles.
        barrier.wait()


def _consumer(
    q: Any,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
    tensor_payload: bool = False,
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
    if tensor_payload:
        # Tensor senders must stay alive until receivers detach their handles.
        barrier.wait()


def _roundtrip_echo(
    request_q: Any,
    response_q: Any,
    total_count: int,
    barrier: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    barrier.wait()
    for _ in range(total_count):
        response_q.put(request_q.get())
    barrier.wait()


def _measure_throughput_once(
    ctx: Any,
    queue_factory: Callable[[], object],
    producers: int,
    consumers: int,
    capacity: int,
    slot_size: int,
    payload: object,
    timed_total: int,
    explicit_warmup: int | None,
    pinned_cpus: list[int] | None,
    *,
    clone_per_send: bool = False,
    tensor_payload: bool = False,
) -> tuple[float, int, int]:
    if timed_total % producers != 0 or timed_total % consumers != 0:
        raise ValueError("messages must divide evenly across producers and consumers")

    quantum = math.lcm(producers, consumers)
    warmup_total = default_warmup_messages(timed_total, capacity, quantum, explicit_warmup)
    warmup_per_producer = warmup_total // producers
    warmup_per_consumer = warmup_total // consumers
    timed_per_producer = timed_total // producers
    timed_per_consumer = timed_total // consumers

    q = queue_factory()
    actual_slot_size = int(getattr(q, "slot_size", slot_size))
    barrier = ctx.Barrier(producers + consumers, timeout=120.0)
    timing_q = ctx.SimpleQueue()

    processes = [
        ctx.Process(
            target=_consumer,
            args=(
                q,
                warmup_per_consumer,
                timed_per_consumer,
                barrier,
                timing_q,
                pinned_cpus,
                producers + idx,
                tensor_payload,
            ),
        )
        for idx in range(consumers)
    ] + [
        ctx.Process(
            target=_producer,
            args=(
                q,
                payload,
                warmup_per_producer,
                timed_per_producer,
                barrier,
                timing_q,
                pinned_cpus,
                idx,
                clone_per_send,
                tensor_payload,
            ),
        )
        for idx in range(producers)
    ]

    try:
        seconds = run_timed_workers(processes, timing_q)
    finally:
        close = getattr(q, "close", None)
        if close is not None:
            close()

    return seconds, warmup_total, actual_slot_size


def _bench_roundtrip_latency(
    ctx: Any,
    queue_factory: Callable[[], object],
    warmup_count: int,
    sample_count: int,
    payload: object,
    pinned_cpus: list[int] | None,
    *,
    idle_us: float = 0.0,
    clone_per_send: bool = False,
) -> tuple[float, float, float]:
    request_q = queue_factory()
    response_q = queue_factory()
    barrier = ctx.Barrier(2, timeout=120.0)
    worker = ctx.Process(
        target=_roundtrip_echo,
        args=(request_q, response_q, warmup_count + sample_count, barrier, pinned_cpus, 1),
    )

    orig_affinity = None
    if pinned_cpus and hasattr(os, "sched_getaffinity"):
        orig_affinity = os.sched_getaffinity(0)

    latencies_us: list[float] = []
    idle_s = idle_us / 1_000_000.0 if idle_us > 0.0 else 0.0

    try:
        if pinned_cpus:
            apply_worker_affinity(pinned_cpus, 0)
        worker.start()
        barrier.wait()
        clone_fn = getattr(payload, "clone") if clone_per_send else None
        for idx in range(warmup_count + sample_count):
            if idle_s > 0.0:
                time.sleep(idle_s)
            msg = clone_fn() if clone_fn is not None else payload
            started_ns = time.perf_counter_ns()
            request_q.put(msg)
            response_q.get()
            elapsed_us = (time.perf_counter_ns() - started_ns) / 1000.0
            if idx >= warmup_count:
                latencies_us.append(elapsed_us)

        # Acknowledge receipt of the last reply outside the timed loop.
        barrier.wait()
        worker.join()
        if worker.exitcode != 0:
            raise RuntimeError(f"roundtrip worker exited with {worker.exitcode}")
    finally:
        if orig_affinity is not None and hasattr(os, "sched_setaffinity"):
            os.sched_setaffinity(0, orig_affinity)
        for q in (request_q, response_q):
            close = getattr(q, "close", None)
            if close is not None:
                close()

    return compute_latency_percentiles(latencies_us)


def _select_roundtrip_counts(
    throughput_msgs_per_s: float,
    payload_size: int,
    explicit_messages: int | None,
    min_duration: float,
    explicit_roundtrip: int | None,
    explicit_parked: int | None,
) -> tuple[int, int, int, int]:
    is_tiny_smoke = (
        min_duration <= 0.0 and explicit_messages is not None and explicit_messages <= 2_000
    )

    if explicit_roundtrip is not None:
        rt_samples = explicit_roundtrip
        rt_warmup = min(1_000, max(16, rt_samples // 10))
    elif is_tiny_smoke:
        assert explicit_messages is not None
        rt_samples = max(4, min(explicit_messages, 64))
        rt_warmup = min(rt_samples, 16)
    else:
        if throughput_msgs_per_s >= 1_000_000 and payload_size <= 16_384:
            rt_samples = 100_000
        elif throughput_msgs_per_s >= 100_000:
            rt_samples = 25_000
        else:
            rt_samples = 5_000
        if payload_size >= 65_536:
            rt_samples = min(rt_samples, max(2_000, int(0.6 * throughput_msgs_per_s)))
        rt_warmup = min(1_000, max(32, rt_samples // 10))

    if explicit_parked is not None:
        parked_samples = explicit_parked
        parked_warmup = min(50, max(4, parked_samples // 10))
    elif is_tiny_smoke:
        assert explicit_messages is not None
        parked_samples = max(4, min(explicit_messages, 16))
        parked_warmup = min(parked_samples, 4)
    else:
        parked_samples = 500 if payload_size >= 262_144 else 1_000
        parked_warmup = 50

    return rt_warmup, rt_samples, parked_warmup, parked_samples


def _bench_queue(
    queue_name: str,
    queue_factory: Callable[[], object],
    topology: str,
    explicit_messages: int | None,
    min_duration: float,
    explicit_warmup: int | None,
    payload_size: int,
    capacity: int,
    slot_size: int,
    payload_kind: str = "bytes",
    start_method: str = "spawn",
    explicit_roundtrip: int | None = None,
    explicit_parked: int | None = None,
    parked_idle_us: float = 300.0,
    pinned_cpus: list[int] | None = None,
) -> BenchResult:
    ctx = mp.get_context(start_method)
    payload = _make_payload(payload_kind, payload_size)
    clone_per_send = payload_kind == "tensor_fresh"
    producers, consumers = validate_topology_counts(topology)
    quantum = math.lcm(producers, consumers)

    def run_once(count: int) -> dict[str, Any]:
        seconds, warmup_total, actual_slot_size = _measure_throughput_once(
            ctx=ctx,
            queue_factory=queue_factory,
            producers=producers,
            consumers=consumers,
            capacity=capacity,
            slot_size=slot_size,
            payload=payload,
            timed_total=count,
            explicit_warmup=explicit_warmup,
            pinned_cpus=pinned_cpus,
            clone_per_send=clone_per_send,
            tensor_payload=payload_kind in {"tensor_shared", "tensor_fresh"},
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
        quantum=quantum,
        payload_size=payload_size,
    )
    seconds = float(run_info["seconds"])
    warmup_messages = int(run_info["warmup_messages"])
    actual_slot_size = int(run_info["slot_size"])
    msgs_per_s = messages / seconds

    rt_warmup, rt_samples, parked_warmup, parked_samples = _select_roundtrip_counts(
        msgs_per_s,
        payload_size,
        explicit_messages,
        min_duration,
        explicit_roundtrip,
        explicit_parked,
    )
    rt_p50, rt_p99, rt_p999 = _bench_roundtrip_latency(
        ctx=ctx,
        queue_factory=queue_factory,
        warmup_count=rt_warmup,
        sample_count=rt_samples,
        payload=payload,
        pinned_cpus=pinned_cpus,
        idle_us=0.0,
        clone_per_send=clone_per_send,
    )
    park_p50, park_p99, park_p999 = _bench_roundtrip_latency(
        ctx=ctx,
        queue_factory=queue_factory,
        warmup_count=parked_warmup,
        sample_count=parked_samples,
        payload=payload,
        pinned_cpus=pinned_cpus,
        idle_us=parked_idle_us,
        clone_per_send=clone_per_send,
    )

    mib = (messages * payload_size) / (1024 * 1024)
    gib = (messages * payload_size) / (1024 * 1024 * 1024)
    torch_queue, torch_version = load_torch_info(start_method)
    return BenchResult(
        queue=queue_name,
        topology=topology,
        payload_kind=payload_kind,
        payload_size=payload_size,
        messages=messages,
        warmup_messages=warmup_messages,
        producers=producers,
        consumers=consumers,
        capacity=capacity,
        slot_size=actual_slot_size,
        seconds=seconds,
        messages_per_second=msgs_per_s,
        ns_per_message=(seconds * 1e9) / messages,
        mib_per_second=mib / seconds,
        gib_per_second=gib / seconds,
        roundtrip_samples=rt_samples,
        roundtrip_p50_us=rt_p50,
        roundtrip_p99_us=rt_p99,
        roundtrip_p999_us=rt_p999,
        parked_idle_us=parked_idle_us,
        parked_rtt_samples=parked_samples,
        parked_rtt_p50_us=park_p50,
        parked_rtt_p99_us=park_p99,
        parked_rtt_p999_us=park_p999,
        pinned_cpus=pinned_cpus,
        cpu_brand=detect_cpu_brand(),
        os_kernel=detect_os_kernel(),
        python_version=sys.version.split()[0],
        platform=platform.platform(),
        machine=platform.machine(),
        start_method=start_method,
        fast_queues_build_profile=fast_build_profile(),
        torch_available=torch_queue is not None,
        torch_version=torch_version,
    )


def _queue_factories(
    capacity: int,
    slot_size: int,
    payload_size: int,
    topology: str,
    include_object_queue: bool = False,
    payload_kind: str = "bytes",
    start_method: str = "spawn",
):
    ctx = mp.get_context(start_method)
    overhead = 4096 if payload_size >= 65_536 else 512
    object_slot = max(slot_size, payload_size + overhead)
    factories: list[tuple[str, Callable[[], object]]] = []
    if payload_kind == "bytes":
        factories.extend(
            [
                (
                    "fast_queues.Queue",
                    lambda: FastQueue(capacity=capacity, slot_size=slot_size),
                ),
                (
                    "fast_queues.FixedQueue",
                    lambda: FastFixedQueue(capacity=capacity, record_size=payload_size),
                ),
            ]
        )
        if topology == "spsc":
            factories.append(
                (
                    "fast_queues.SpscQueue",
                    lambda: FastSpscQueue(capacity=capacity, slot_size=slot_size),
                )
            )
            factories.append(
                (
                    "fast_queues.FixedSpscQueue",
                    lambda: FastFixedSpscQueue(capacity=capacity, record_size=payload_size),
                )
            )
        if include_object_queue:
            factories.append(
                (
                    "fast_queues.ObjectQueue",
                    lambda: FastObjectQueue(capacity=capacity, slot_size=object_slot, spsc=False),
                )
            )
            if topology == "spsc":
                factories.append(
                    (
                        "fast_queues.ObjectQueue (spsc=True)",
                        lambda: FastObjectQueue(
                            capacity=capacity, slot_size=object_slot, spsc=True
                        ),
                    )
                )
    elif payload_kind in {"dict", "oob"}:
        factories.append(
            (
                "fast_queues.ObjectQueue",
                lambda: FastObjectQueue(capacity=capacity, slot_size=object_slot, spsc=False),
            )
        )
        if topology == "spsc":
            factories.append(
                (
                    "fast_queues.ObjectQueue (spsc=True)",
                    lambda: FastObjectQueue(capacity=capacity, slot_size=object_slot, spsc=True),
                )
            )
    elif payload_kind in {"tensor_shared", "tensor_fresh"}:
        _require_torch()
        shared_slot = max(slot_size, 2048)
        factories.append(
            (
                "fast_queues.TorchQueue (shared)",
                lambda: FastTorchQueue(
                    capacity=capacity, slot_size=shared_slot, spsc=False, tensor_mode="shared"
                ),
            )
        )
        if topology == "spsc":
            factories.append(
                (
                    "fast_queues.TorchQueue (shared, spsc=True)",
                    lambda: FastTorchQueue(
                        capacity=capacity, slot_size=shared_slot, spsc=True, tensor_mode="shared"
                    ),
                )
            )
        if payload_kind == "tensor_fresh":
            factories.extend(
                [
                    (
                        "fast_queues.TorchQueue (inline)",
                        lambda: FastTorchQueue(
                            capacity=capacity,
                            slot_size=object_slot,
                            spsc=False,
                            tensor_mode="inline",
                        ),
                    ),
                    (
                        "fast_queues.TorchQueue (auto)",
                        lambda: FastTorchQueue(
                            capacity=capacity,
                            slot_size=object_slot,
                            spsc=False,
                            tensor_mode="auto",
                        ),
                    ),
                ]
            )
            if topology == "spsc":
                factories.extend(
                    [
                        (
                            "fast_queues.TorchQueue (inline, spsc=True)",
                            lambda: FastTorchQueue(
                                capacity=capacity,
                                slot_size=object_slot,
                                spsc=True,
                                tensor_mode="inline",
                            ),
                        ),
                        (
                            "fast_queues.TorchQueue (auto, spsc=True)",
                            lambda: FastTorchQueue(
                                capacity=capacity,
                                slot_size=object_slot,
                                spsc=True,
                                tensor_mode="auto",
                            ),
                        ),
                    ]
                )
        torch_queue, _torch_version = load_torch_info(start_method)
        if torch_queue is None:
            raise SystemExit("PyTorch ('torch') is required for tensor_* payload benchmarks")
        factories.append(("torch.multiprocessing.Queue", lambda: torch_queue(maxsize=capacity)))
        return factories
    else:
        raise ValueError(f"unknown payload_kind {payload_kind}")

    factories.extend(
        [
            ("multiprocessing.Queue", lambda: ctx.Queue(maxsize=capacity)),
            ("multiprocessing.SimpleQueue", lambda: ctx.SimpleQueue()),
        ]
    )
    torch_queue, _torch_version = load_torch_info(start_method)
    if torch_queue is not None:
        factories.append(("torch.multiprocessing.Queue", lambda: torch_queue(maxsize=capacity)))
    return factories


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=None)
    parser.add_argument("--min-duration", type=float, default=None)
    parser.add_argument("--warmup-messages", type=int, default=None)
    parser.add_argument("--roundtrip-messages", type=int, default=None)
    parser.add_argument("--parked-roundtrip-messages", type=int, default=None)
    parser.add_argument("--parked-idle-us", type=float, default=300.0)
    parser.add_argument("--pin-cpus", type=str, default=None)
    parser.add_argument("--payload-size", type=int, default=1024)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--slot-size", type=int, default=4096)
    parser.add_argument("--topology", choices=["spsc", "mpsc", "mpmc"], default="spsc")
    parser.add_argument(
        "--payload-kind",
        choices=["bytes", "dict", "oob", "tensor_shared", "tensor_fresh"],
        default="bytes",
    )
    parser.add_argument(
        "--start-method",
        choices=["spawn", "fork", "forkserver"],
        default="spawn",
    )
    parser.add_argument("--include-object-queue", action="store_true")
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    if args.start_method not in mp.get_all_start_methods():
        raise SystemExit(f"start method {args.start_method!r} is not supported on this platform")

    explicit_messages, min_duration = resolve_duration_and_messages(
        args.messages,
        args.min_duration,
        default_min_duration=1.0,
    )
    pinned_cpus = parse_pin_cpus(args.pin_cpus)

    records = [
        asdict(
            _bench_queue(
                name,
                factory,
                args.topology,
                explicit_messages,
                min_duration,
                args.warmup_messages,
                args.payload_size,
                args.capacity,
                args.slot_size,
                payload_kind=args.payload_kind,
                start_method=args.start_method,
                explicit_roundtrip=args.roundtrip_messages,
                explicit_parked=args.parked_roundtrip_messages,
                parked_idle_us=args.parked_idle_us,
                pinned_cpus=pinned_cpus,
            )
        )
        for name, factory in _queue_factories(
            args.capacity,
            args.slot_size,
            args.payload_size,
            args.topology,
            include_object_queue=args.include_object_queue,
            payload_kind=args.payload_kind,
            start_method=args.start_method,
        )
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'queue':44} {'msgs/s':>13} {'ns/msg':>10} {'GiB/s':>8} "
        f"{'rt p50':>9} {'rt p99':>9} {'rt p99.9':>10} "
        f"{'park p50':>10} {'park p99':>10} {'seconds':>9}"
    )
    for record in records:
        print(
            f"{record['queue']:44} "
            f"{record['messages_per_second']:13.0f} "
            f"{record['ns_per_message']:10.1f} "
            f"{record['gib_per_second']:8.3f} "
            f"{record['roundtrip_p50_us']:9.2f} "
            f"{record['roundtrip_p99_us']:9.2f} "
            f"{record['roundtrip_p999_us']:10.2f} "
            f"{record['parked_rtt_p50_us']:10.2f} "
            f"{record['parked_rtt_p99_us']:10.2f} "
            f"{record['seconds']:9.4f}"
        )


if __name__ == "__main__":
    main()
