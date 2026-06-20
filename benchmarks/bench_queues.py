from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import statistics
import sys
import time
import warnings
from dataclasses import asdict, dataclass
from typing import Callable

from fast_multiprocessing import FixedQueue as FastFixedQueue
from fast_multiprocessing import FixedSpscQueue as FastFixedSpscQueue
from fast_multiprocessing import Queue as FastQueue
from fast_multiprocessing import SpscQueue as FastSpscQueue
from fast_multiprocessing import build_profile as fast_build_profile


def _load_torch_info():
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            import torch  # type: ignore
            import torch.multiprocessing as torch_mp  # type: ignore
    except Exception:
        return None, None
    return torch_mp.Queue, torch.__version__


@dataclass
class BenchResult:
    queue: str
    topology: str
    payload_size: int
    messages: int
    producers: int
    consumers: int
    capacity: int
    slot_size: int
    seconds: float
    messages_per_second: float
    mib_per_second: float
    latency_p50_us: float
    latency_p99_us: float
    roundtrip_p50_us: float
    roundtrip_p99_us: float
    python_version: str
    platform: str
    machine: str
    start_method: str
    fast_multiprocessing_build_profile: str
    torch_available: bool
    torch_version: str | None


def _wait_for_start(start_event=None, ready_q=None) -> None:
    if ready_q is not None:
        ready_q.put(None)
    if start_event is not None:
        start_event.wait()


def _wait_for_ready(ready_q, count: int) -> None:
    for _ in range(count):
        ready_q.get(timeout=10)


def _producer(q, payload: bytes, count: int, start_event=None, ready_q=None) -> None:
    _wait_for_start(start_event, ready_q)
    for _ in range(count):
        q.put(payload)


def _consumer(q, count: int, start_event=None, ready_q=None) -> None:
    _wait_for_start(start_event, ready_q)
    for _ in range(count):
        q.get()


def _latency_producer(q, payload_size: int, count: int, start_event=None, ready_q=None) -> None:
    _wait_for_start(start_event, ready_q)
    padding = b"x" * max(payload_size - 8, 0)
    for _ in range(count):
        started_ns = time.perf_counter_ns()
        q.put(started_ns.to_bytes(8, "little") + padding)


def _latency_consumer(q, count: int, out: mp.Queue, start_event=None, ready_q=None) -> None:
    _wait_for_start(start_event, ready_q)
    latencies_us: list[float] = []
    for _ in range(count):
        payload = q.get()
        started_ns = int.from_bytes(payload[:8], "little")
        latencies_us.append((time.perf_counter_ns() - started_ns) / 1000.0)
    out.put(latencies_us)


def _roundtrip_echo(request_q, response_q, count: int, start_event=None, ready_q=None) -> None:
    _wait_for_start(start_event, ready_q)
    for _ in range(count):
        response_q.put(request_q.get())


def _bench_queue(
    queue_name: str,
    queue_factory: Callable[[], object],
    topology: str,
    messages: int,
    payload_size: int,
    capacity: int,
    slot_size: int,
) -> BenchResult:
    ctx = mp.get_context("spawn")
    payload = b"x" * payload_size
    if topology == "spsc":
        producers = 1
        consumers = 1
    elif topology == "mpsc":
        producers = 4
        consumers = 1
    elif topology == "mpmc":
        producers = 4
        consumers = 4
    else:
        raise ValueError(f"unknown topology {topology}")

    q = queue_factory()
    actual_slot_size = int(getattr(q, "slot_size", slot_size))
    per_producer = messages // producers
    produced_total = per_producer * producers
    per_consumer = produced_total // consumers
    consumed_total = per_consumer * consumers
    if consumed_total != produced_total:
        raise ValueError("messages must divide evenly across producers and consumers")

    start_event = ctx.Event()
    ready_q = ctx.Queue()
    consumer_processes = [
        ctx.Process(target=_consumer, args=(q, per_consumer, start_event, ready_q))
        for _ in range(consumers)
    ]
    producer_processes = [
        ctx.Process(target=_producer, args=(q, payload, per_producer, start_event, ready_q))
        for _ in range(producers)
    ]

    for process in consumer_processes:
        process.start()
    for process in producer_processes:
        process.start()
    _wait_for_ready(ready_q, len(consumer_processes) + len(producer_processes))
    start = time.perf_counter()
    start_event.set()
    for process in producer_processes:
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"producer exited with {process.exitcode}")
    for process in consumer_processes:
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"consumer exited with {process.exitcode}")
    seconds = time.perf_counter() - start

    close = getattr(q, "close", None)
    if close is not None:
        close()
    ready_q.close()

    latency_p50_us, latency_p99_us = _bench_latency(
        queue_factory=queue_factory,
        topology=topology,
        messages=min(consumed_total, 5000),
        payload_size=payload_size,
    )
    roundtrip_p50_us, roundtrip_p99_us = _bench_roundtrip_latency(
        queue_factory=queue_factory,
        messages=min(consumed_total, 2000),
        payload_size=payload_size,
    )

    mib = (consumed_total * payload_size) / (1024 * 1024)
    torch_queue, torch_version = _load_torch_info()
    return BenchResult(
        queue=queue_name,
        topology=topology,
        payload_size=payload_size,
        messages=consumed_total,
        producers=producers,
        consumers=consumers,
        capacity=capacity,
        slot_size=actual_slot_size,
        seconds=seconds,
        messages_per_second=consumed_total / seconds,
        mib_per_second=mib / seconds,
        latency_p50_us=latency_p50_us,
        latency_p99_us=latency_p99_us,
        roundtrip_p50_us=roundtrip_p50_us,
        roundtrip_p99_us=roundtrip_p99_us,
        python_version=sys.version.split()[0],
        platform=platform.platform(),
        machine=platform.machine(),
        start_method="spawn",
        fast_multiprocessing_build_profile=fast_build_profile(),
        torch_available=torch_queue is not None,
        torch_version=torch_version,
    )


def _bench_latency(
    queue_factory: Callable[[], object],
    topology: str,
    messages: int,
    payload_size: int,
) -> tuple[float, float]:
    ctx = mp.get_context("spawn")
    if topology == "spsc":
        producers = 1
        consumers = 1
    elif topology == "mpsc":
        producers = 4
        consumers = 1
    elif topology == "mpmc":
        producers = 4
        consumers = 4
    else:
        raise ValueError(f"unknown topology {topology}")

    per_producer = messages // producers
    produced_total = per_producer * producers
    per_consumer = produced_total // consumers
    consumed_total = per_consumer * consumers
    if consumed_total != produced_total:
        raise ValueError("messages must divide evenly across producers and consumers")

    q = queue_factory()
    out = ctx.Queue()
    start_event = ctx.Event()
    ready_q = ctx.Queue()
    consumer_processes = [
        ctx.Process(
            target=_latency_consumer,
            args=(q, per_consumer, out, start_event, ready_q),
        )
        for _ in range(consumers)
    ]
    producer_processes = [
        ctx.Process(
            target=_latency_producer,
            args=(q, payload_size, per_producer, start_event, ready_q),
        )
        for _ in range(producers)
    ]

    for process in consumer_processes:
        process.start()
    for process in producer_processes:
        process.start()
    _wait_for_ready(ready_q, len(consumer_processes) + len(producer_processes))
    start_event.set()
    for process in producer_processes:
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"latency producer exited with {process.exitcode}")
    for process in consumer_processes:
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"latency consumer exited with {process.exitcode}")

    latencies_us: list[float] = []
    for _ in range(consumers):
        latencies_us.extend(out.get(timeout=1))

    close = getattr(q, "close", None)
    if close is not None:
        close()
    ready_q.close()

    latencies_us.sort()
    p50 = statistics.median(latencies_us)
    p99_index = min(len(latencies_us) - 1, max(0, int(len(latencies_us) * 0.99) - 1))
    return p50, latencies_us[p99_index]


def _bench_roundtrip_latency(
    queue_factory: Callable[[], object],
    messages: int,
    payload_size: int,
) -> tuple[float, float]:
    ctx = mp.get_context("spawn")
    request_q = queue_factory()
    response_q = queue_factory()
    payload = b"x" * payload_size
    start_event = ctx.Event()
    ready_q = ctx.Queue()
    worker = ctx.Process(
        target=_roundtrip_echo,
        args=(request_q, response_q, messages, start_event, ready_q),
    )
    worker.start()
    _wait_for_ready(ready_q, 1)
    start_event.set()

    latencies_us: list[float] = []
    for _ in range(messages):
        started_ns = time.perf_counter_ns()
        request_q.put(payload)
        response_q.get()
        latencies_us.append((time.perf_counter_ns() - started_ns) / 1000.0)

    worker.join()
    if worker.exitcode != 0:
        raise RuntimeError(f"roundtrip worker exited with {worker.exitcode}")

    for q in (request_q, response_q):
        close = getattr(q, "close", None)
        if close is not None:
            close()
    ready_q.close()

    latencies_us.sort()
    p50 = statistics.median(latencies_us)
    p99_index = min(len(latencies_us) - 1, max(0, int(len(latencies_us) * 0.99) - 1))
    return p50, latencies_us[p99_index]


def _queue_factories(capacity: int, slot_size: int, payload_size: int, topology: str):
    ctx = mp.get_context("spawn")
    factories: list[tuple[str, Callable[[], object]]] = [
        (
            "fast_multiprocessing.Queue",
            lambda: FastQueue(capacity=capacity, slot_size=slot_size),
        ),
        (
            "fast_multiprocessing.FixedQueue",
            lambda: FastFixedQueue(capacity=capacity, record_size=payload_size),
        ),
    ]
    if topology == "spsc":
        factories.append(
            (
                "fast_multiprocessing.SpscQueue",
                lambda: FastSpscQueue(capacity=capacity, slot_size=slot_size),
            )
        )
        factories.append(
            (
                "fast_multiprocessing.FixedSpscQueue",
                lambda: FastFixedSpscQueue(capacity=capacity, record_size=payload_size),
            )
        )
    factories.extend(
        [
            ("multiprocessing.Queue", lambda: ctx.Queue(maxsize=capacity)),
            ("multiprocessing.SimpleQueue", lambda: ctx.SimpleQueue()),
        ]
    )
    torch_queue, _torch_version = _load_torch_info()
    if torch_queue is not None:
        factories.append(("torch.multiprocessing.Queue", lambda: torch_queue(maxsize=capacity)))
    return factories


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=100_000)
    parser.add_argument("--payload-size", type=int, default=1024)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--slot-size", type=int, default=4096)
    parser.add_argument("--topology", choices=["spsc", "mpsc", "mpmc"], default="spsc")
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    records = [
        asdict(
            _bench_queue(
                name,
                factory,
                args.topology,
                args.messages,
                args.payload_size,
                args.capacity,
                args.slot_size,
            )
        )
        for name, factory in _queue_factories(
            args.capacity,
            args.slot_size,
            args.payload_size,
            args.topology,
        )
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'queue':34} {'msgs/s':>14} {'MiB/s':>12} "
        f"{'p50 us':>12} {'p99 us':>12} "
        f"{'rt p50 us':>12} {'rt p99 us':>12} {'seconds':>10}"
    )
    for record in records:
        print(
            f"{record['queue']:34} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['latency_p50_us']:12.2f} "
            f"{record['latency_p99_us']:12.2f} "
            f"{record['roundtrip_p50_us']:12.2f} "
            f"{record['roundtrip_p99_us']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
