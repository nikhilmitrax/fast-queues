from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import sys
import time
from dataclasses import asdict, dataclass
from typing import Callable

from fast_multiprocessing import Queue as FastQueue


def _load_torch_queue():
    try:
        import torch.multiprocessing as torch_mp  # type: ignore
    except Exception:
        return None
    return torch_mp.Queue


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
    python_version: str
    platform: str
    machine: str
    start_method: str
    torch_available: bool


def _producer(q, payload: bytes, count: int) -> None:
    for _ in range(count):
        q.put(payload)


def _consumer(q, count: int) -> None:
    for _ in range(count):
        q.get()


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
    per_producer = messages // producers
    produced_total = per_producer * producers
    per_consumer = produced_total // consumers
    consumed_total = per_consumer * consumers
    if consumed_total != produced_total:
        raise ValueError("messages must divide evenly across producers and consumers")

    consumer_processes = [
        ctx.Process(target=_consumer, args=(q, per_consumer)) for _ in range(consumers)
    ]
    producer_processes = [
        ctx.Process(target=_producer, args=(q, payload, per_producer))
        for _ in range(producers)
    ]

    start = time.perf_counter()
    for process in consumer_processes:
        process.start()
    for process in producer_processes:
        process.start()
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

    mib = (consumed_total * payload_size) / (1024 * 1024)
    return BenchResult(
        queue=queue_name,
        topology=topology,
        payload_size=payload_size,
        messages=consumed_total,
        producers=producers,
        consumers=consumers,
        capacity=capacity,
        slot_size=slot_size,
        seconds=seconds,
        messages_per_second=consumed_total / seconds,
        mib_per_second=mib / seconds,
        python_version=sys.version.split()[0],
        platform=platform.platform(),
        machine=platform.machine(),
        start_method="spawn",
        torch_available=_load_torch_queue() is not None,
    )


def _queue_factories(capacity: int, slot_size: int):
    ctx = mp.get_context("spawn")
    factories: list[tuple[str, Callable[[], object]]] = [
        (
            "fast_multiprocessing.Queue",
            lambda: FastQueue(capacity=capacity, slot_size=slot_size),
        ),
        ("multiprocessing.Queue", lambda: ctx.Queue(maxsize=capacity)),
        ("multiprocessing.SimpleQueue", lambda: ctx.SimpleQueue()),
    ]
    torch_queue = _load_torch_queue()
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
        for name, factory in _queue_factories(args.capacity, args.slot_size)
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(f"{'queue':34} {'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}")
    for record in records:
        print(
            f"{record['queue']:34} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
