"""PyTorch tensor IPC benchmark comparing TorchQueue vs. torch.multiprocessing.Queue."""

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
from fast_queues import TorchQueue as FastTorchQueue  # noqa: E402
from fast_queues import build_profile as fast_build_profile  # noqa: E402


@dataclass
class TorchBenchResult:
    workload: str
    sharing_strategy: str
    queue: str
    tensor_mode: str | None
    topology: str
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
    torch_version: str


def _require_torch() -> tuple[Any, Any]:
    torch_queue, torch_version = load_torch_info()
    if torch_queue is None or torch_version is None:
        raise SystemExit("PyTorch ('torch') is required to run benchmarks/bench_torch.py")
    import torch  # type: ignore
    import torch.multiprocessing as torch_mp  # type: ignore

    return torch, torch_mp


def _configure_sharing_strategy(torch_mp: Any, strategy: str) -> str:
    if strategy != "default":
        available = list(torch_mp.get_all_sharing_strategies())
        if strategy not in available:
            raise SystemExit(
                f"sharing strategy {strategy!r} is not supported; available: {available}"
            )
        torch_mp.set_sharing_strategy(strategy)
    return str(torch_mp.get_sharing_strategy())


def _capacity_for_payload(payload_size: int) -> int:
    if payload_size <= 1024:
        return 1024
    if payload_size <= 4096:
        return 512
    if payload_size <= 65_536:
        return 128
    return 32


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


def _make_template(torch: Any, workload: str, payload_size: int) -> Any:
    tensor = torch.ones(payload_size, dtype=torch.uint8)
    if workload == "shared":
        tensor.share_memory_()
        return tensor
    if workload == "fresh":
        return tensor
    if workload == "batch_dict":
        return {"step": 1, "label": 7, "image": tensor}
    raise ValueError(f"unknown workload {workload}")


def _next_item(template: Any, workload: str) -> Any:
    if workload == "shared":
        return template
    if workload == "fresh":
        return template.clone()
    if workload == "batch_dict":
        return {
            "step": template["step"],
            "label": template["label"],
            "image": template["image"].clone(),
        }
    raise ValueError(f"unknown workload {workload}")


def _producer(
    q: Any,
    workload: str,
    payload_size: int,
    sharing_strategy: str,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    torch, torch_mp = _require_torch()
    _configure_sharing_strategy(torch_mp, sharing_strategy)
    template = _make_template(torch, workload, payload_size)

    if workload == "shared":
        for _ in range(warmup_count):
            q.put(template)
        barrier.wait()
        started_ns = time.perf_counter_ns()
        for _ in range(timed_count):
            q.put(template)
        finished_ns = time.perf_counter_ns()
    else:
        for _ in range(warmup_count):
            q.put(_next_item(template, workload))
        barrier.wait()
        started_ns = time.perf_counter_ns()
        for _ in range(timed_count):
            q.put(_next_item(template, workload))
        finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))
    # Keep tensor senders alive until every receiver has detached its handles.
    barrier.wait()


def _consumer(
    q: Any,
    sharing_strategy: str,
    warmup_count: int,
    timed_count: int,
    barrier: Any,
    timing_q: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    _torch, torch_mp = _require_torch()
    _configure_sharing_strategy(torch_mp, sharing_strategy)
    for _ in range(warmup_count):
        q.get()
    barrier.wait()
    started_ns = time.perf_counter_ns()
    for _ in range(timed_count):
        q.get()
    finished_ns = time.perf_counter_ns()
    timing_q.put((started_ns, finished_ns))
    # Keep tensor senders alive until every receiver has detached its handles.
    barrier.wait()


def _roundtrip_echo(
    request_q: Any,
    response_q: Any,
    sharing_strategy: str,
    total_count: int,
    barrier: Any,
    pinned_cpus: list[int] | None,
    worker_slot: int,
) -> None:
    apply_worker_affinity(pinned_cpus, worker_slot)
    _torch, torch_mp = _require_torch()
    _configure_sharing_strategy(torch_mp, sharing_strategy)
    barrier.wait()
    for _ in range(total_count):
        response_q.put(request_q.get())
    barrier.wait()


def _close_queue(q: Any) -> None:
    close_global = getattr(q, "close_global", None)
    if callable(close_global):
        close_global()
        return
    close = getattr(q, "close", None)
    if callable(close):
        close()
    join_thread = getattr(q, "join_thread", None)
    if callable(join_thread):
        try:
            join_thread()
        except Exception:
            pass


def _measure_throughput_once(
    ctx: Any,
    queue_factory: Callable[[], object],
    producers: int,
    consumers: int,
    capacity: int,
    default_slot_size: int,
    workload: str,
    payload_size: int,
    sharing_strategy: str,
    timed_total: int,
    explicit_warmup: int | None,
    pinned_cpus: list[int] | None,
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
    actual_slot_size = int(getattr(q, "slot_size", default_slot_size))
    barrier = ctx.Barrier(producers + consumers, timeout=120.0)
    timing_q = ctx.SimpleQueue()

    processes = [
        ctx.Process(
            target=_consumer,
            args=(
                q,
                sharing_strategy,
                warmup_per_consumer,
                timed_per_consumer,
                barrier,
                timing_q,
                pinned_cpus,
                producers + idx,
            ),
        )
        for idx in range(consumers)
    ] + [
        ctx.Process(
            target=_producer,
            args=(
                q,
                workload,
                payload_size,
                sharing_strategy,
                warmup_per_producer,
                timed_per_producer,
                barrier,
                timing_q,
                pinned_cpus,
                idx,
            ),
        )
        for idx in range(producers)
    ]

    try:
        seconds = run_timed_workers(processes, timing_q)
    finally:
        _close_queue(q)

    return seconds, warmup_total, actual_slot_size


def _bench_roundtrip_latency(
    ctx: Any,
    torch: Any,
    queue_factory: Callable[[], object],
    warmup_count: int,
    sample_count: int,
    workload: str,
    payload_size: int,
    sharing_strategy: str,
    pinned_cpus: list[int] | None,
    *,
    idle_us: float = 0.0,
) -> tuple[float, float, float]:
    request_q = queue_factory()
    response_q = queue_factory()
    barrier = ctx.Barrier(2, timeout=120.0)
    worker = ctx.Process(
        target=_roundtrip_echo,
        args=(
            request_q,
            response_q,
            sharing_strategy,
            warmup_count + sample_count,
            barrier,
            pinned_cpus,
            1,
        ),
    )

    orig_affinity = None
    if pinned_cpus and hasattr(os, "sched_getaffinity"):
        orig_affinity = os.sched_getaffinity(0)

    template = _make_template(torch, workload, payload_size)
    latencies_us: list[float] = []
    idle_s = idle_us / 1_000_000.0 if idle_us > 0.0 else 0.0

    try:
        if pinned_cpus:
            apply_worker_affinity(pinned_cpus, 0)
        worker.start()
        barrier.wait()
        for idx in range(warmup_count + sample_count):
            if idle_s > 0.0:
                time.sleep(idle_s)
            msg = _next_item(template, workload)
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
        _close_queue(request_q)
        _close_queue(response_q)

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
        rt_warmup = min(500, max(16, rt_samples // 10))
    elif is_tiny_smoke:
        assert explicit_messages is not None
        rt_samples = max(4, min(explicit_messages, 32))
        rt_warmup = min(rt_samples, 8)
    else:
        if throughput_msgs_per_s >= 500_000 and payload_size <= 16_384:
            rt_samples = 25_000
        elif throughput_msgs_per_s >= 50_000:
            rt_samples = 10_000
        else:
            rt_samples = 2_000
        if payload_size >= 65_536:
            rt_samples = min(rt_samples, max(1_000, int(0.5 * throughput_msgs_per_s)))
        rt_warmup = min(500, max(16, rt_samples // 10))

    if explicit_parked is not None:
        parked_samples = explicit_parked
        parked_warmup = min(50, max(4, parked_samples // 10))
    elif is_tiny_smoke:
        assert explicit_messages is not None
        parked_samples = max(4, min(explicit_messages, 16))
        parked_warmup = min(parked_samples, 4)
    else:
        parked_samples = 250 if payload_size >= 262_144 else 500
        parked_warmup = 32

    return rt_warmup, rt_samples, parked_warmup, parked_samples


def _bench_entry(
    *,
    torch: Any,
    torch_version: str,
    workload: str,
    sharing_strategy: str,
    queue_name: str,
    tensor_mode: str | None,
    queue_factory: Callable[[], object],
    topology: str,
    explicit_messages: int | None,
    min_duration: float,
    explicit_warmup: int | None,
    payload_size: int,
    capacity: int,
    default_slot_size: int,
    start_method: str,
    explicit_roundtrip: int | None,
    explicit_parked: int | None,
    parked_idle_us: float,
    pinned_cpus: list[int] | None,
) -> TorchBenchResult:
    ctx = mp.get_context(start_method)
    producers, consumers = validate_topology_counts(topology)
    quantum = math.lcm(producers, consumers)

    def run_once(count: int) -> dict[str, Any]:
        seconds, warmup_total, actual_slot_size = _measure_throughput_once(
            ctx=ctx,
            queue_factory=queue_factory,
            producers=producers,
            consumers=consumers,
            capacity=capacity,
            default_slot_size=default_slot_size,
            workload=workload,
            payload_size=payload_size,
            sharing_strategy=sharing_strategy,
            timed_total=count,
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
        quantum=quantum,
        payload_size=payload_size,
        default_probe_cap=4_096,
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
        torch=torch,
        queue_factory=queue_factory,
        warmup_count=rt_warmup,
        sample_count=rt_samples,
        workload=workload,
        payload_size=payload_size,
        sharing_strategy=sharing_strategy,
        pinned_cpus=pinned_cpus,
        idle_us=0.0,
    )
    park_p50, park_p99, park_p999 = _bench_roundtrip_latency(
        ctx=ctx,
        torch=torch,
        queue_factory=queue_factory,
        warmup_count=parked_warmup,
        sample_count=parked_samples,
        workload=workload,
        payload_size=payload_size,
        sharing_strategy=sharing_strategy,
        pinned_cpus=pinned_cpus,
        idle_us=parked_idle_us,
    )

    mib = (messages * payload_size) / (1024 * 1024)
    gib = (messages * payload_size) / (1024 * 1024 * 1024)
    return TorchBenchResult(
        workload=workload,
        sharing_strategy=sharing_strategy,
        queue=queue_name,
        tensor_mode=tensor_mode,
        topology=topology,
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
        torch_version=torch_version,
    )


def _queue_entries(
    *,
    torch_queue_cls: Any,
    workload: str,
    topology: str,
    capacity: int,
    payload_size: int,
) -> list[tuple[str, str | None, Callable[[], object], int]]:
    shared_slot = 4096
    overhead = 4096 if payload_size >= 65_536 else 1024
    inline_slot = max(4096, payload_size + overhead)
    entries: list[tuple[str, str | None, Callable[[], object], int]] = []

    if workload == "shared":
        entries.append(
            (
                "fast_queues.TorchQueue (shared)",
                "shared",
                lambda c=capacity, s=shared_slot: FastTorchQueue(
                    capacity=c, slot_size=s, spsc=False, tensor_mode="shared"
                ),
                shared_slot,
            )
        )
        if topology == "spsc":
            entries.append(
                (
                    "fast_queues.TorchQueue (shared, spsc=True)",
                    "shared",
                    lambda c=capacity, s=shared_slot: FastTorchQueue(
                        capacity=c, slot_size=s, spsc=True, tensor_mode="shared"
                    ),
                    shared_slot,
                )
            )
    else:
        for mode in ("shared", "inline", "auto"):
            slot = shared_slot if mode == "shared" else inline_slot
            entries.append(
                (
                    f"fast_queues.TorchQueue ({mode})",
                    mode,
                    lambda c=capacity, s=slot, m=mode: FastTorchQueue(
                        capacity=c, slot_size=s, spsc=False, tensor_mode=m  # type: ignore[arg-type]
                    ),
                    slot,
                )
            )
            if topology == "spsc":
                entries.append(
                    (
                        f"fast_queues.TorchQueue ({mode}, spsc=True)",
                        mode,
                        lambda c=capacity, s=slot, m=mode: FastTorchQueue(
                            capacity=c, slot_size=s, spsc=True, tensor_mode=m  # type: ignore[arg-type]
                        ),
                        slot,
                    )
                )

    entries.append(
        (
            "torch.multiprocessing.Queue",
            None,
            lambda c=capacity: torch_queue_cls(maxsize=c),
            0,
        )
    )
    return entries


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--workload",
        choices=["all", "shared", "fresh", "batch_dict"],
        default="all",
    )
    parser.add_argument("--payload-sizes", default="64,4096,65536,1048576")
    parser.add_argument("--topology", choices=["spsc", "mpsc", "mpmc"], default="spsc")
    parser.add_argument(
        "--sharing-strategy",
        choices=["default", "file_system", "file_descriptor"],
        default="default",
    )
    parser.add_argument("--messages", type=int, default=None)
    parser.add_argument("--min-duration", type=float, default=None)
    parser.add_argument("--warmup-messages", type=int, default=None)
    parser.add_argument("--roundtrip-messages", type=int, default=None)
    parser.add_argument("--parked-roundtrip-messages", type=int, default=None)
    parser.add_argument("--parked-idle-us", type=float, default=300.0)
    parser.add_argument("--capacity", type=int, default=None)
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

    torch, torch_mp = _require_torch()
    effective_strategy = _configure_sharing_strategy(torch_mp, args.sharing_strategy)
    payload_sizes = _parse_payload_sizes(args.payload_sizes)
    workloads = ["shared", "fresh", "batch_dict"] if args.workload == "all" else [args.workload]
    explicit_messages, min_duration = resolve_duration_and_messages(
        args.messages,
        args.min_duration,
        default_min_duration=1.0,
    )
    pinned_cpus = parse_pin_cpus(args.pin_cpus)

    records: list[dict[str, Any]] = []
    for workload in workloads:
        for payload_size in payload_sizes:
            capacity = (
                args.capacity if args.capacity is not None else _capacity_for_payload(payload_size)
            )
            for queue_name, tensor_mode, factory, default_slot in _queue_entries(
                torch_queue_cls=torch_mp.get_context(args.start_method).Queue,
                workload=workload,
                topology=args.topology,
                capacity=capacity,
                payload_size=payload_size,
            ):
                records.append(
                    asdict(
                        _bench_entry(
                            torch=torch,
                            torch_version=str(torch.__version__),
                            workload=workload,
                            sharing_strategy=effective_strategy,
                            queue_name=queue_name,
                            tensor_mode=tensor_mode,
                            queue_factory=factory,
                            topology=args.topology,
                            explicit_messages=explicit_messages,
                            min_duration=min_duration,
                            explicit_warmup=args.warmup_messages,
                            payload_size=payload_size,
                            capacity=capacity,
                            default_slot_size=default_slot,
                            start_method=args.start_method,
                            explicit_roundtrip=args.roundtrip_messages,
                            explicit_parked=args.parked_roundtrip_messages,
                            parked_idle_us=args.parked_idle_us,
                            pinned_cpus=pinned_cpus,
                        )
                    )
                )

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'workload':11} {'bytes':>9} {'queue':49} {'msgs/s':>12} "
        f"{'ns/msg':>10} {'GiB/s':>8} {'rt p50':>9} {'rt p99':>9} {'park p50':>10}"
    )
    for record in records:
        print(
            f"{record['workload']:11} "
            f"{record['payload_size']:9} "
            f"{record['queue']:49} "
            f"{record['messages_per_second']:12.0f} "
            f"{record['ns_per_message']:10.1f} "
            f"{record['gib_per_second']:8.3f} "
            f"{record['roundtrip_p50_us']:9.2f} "
            f"{record['roundtrip_p99_us']:9.2f} "
            f"{record['parked_rtt_p50_us']:10.2f}"
        )


if __name__ == "__main__":
    main()
