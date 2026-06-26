from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import sys
import time
from dataclasses import asdict, dataclass

from fast_multiprocessing import FixedQueue, FixedSpscQueue, Queue, SpscQueue
from fast_multiprocessing import build_profile as fast_build_profile

try:
    from bench_queues import _producer, _wait_for_ready, _wait_for_start
except ModuleNotFoundError:
    from benchmarks.bench_queues import _producer, _wait_for_ready, _wait_for_start


@dataclass
class GetIntoBenchResult:
    queue: str
    receive_mode: str
    payload_size: int
    messages: int
    capacity: int
    slot_size: int
    seconds: float
    messages_per_second: float
    mib_per_second: float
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


def _queue_slot_size(q, requested_slot_size: int) -> int:
    slot_size = getattr(q, "slot_size", requested_slot_size)
    if callable(slot_size):
        slot_size = slot_size()
    return int(slot_size)


def _bytes_consumer(q, count: int, start_event=None, ready_q=None) -> None:
    _wait_for_start(start_event, ready_q)
    for _ in range(count):
        q.get()


def _get_into_consumer(
    q,
    count: int,
    slot_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(slot_size)
    for _ in range(count):
        q.get_into(buffer)


def _get_into_memoryview_consumer(
    q,
    count: int,
    slot_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(slot_size)
    view = memoryview(buffer)
    for _ in range(count):
        q.get_into(view)


def _bench_mode(
    queue_name: str,
    queue_factory,
    receive_mode: str,
    messages: int,
    payload_size: int,
    capacity: int,
    slot_size: int,
) -> GetIntoBenchResult:
    ctx = mp.get_context("spawn")
    q = queue_factory(capacity, slot_size, payload_size)
    actual_slot_size = _queue_slot_size(q, slot_size)
    payload = b"x" * payload_size
    start_event = ctx.Event()
    ready_q = ctx.Queue()

    if receive_mode == "bytes":
        consumer = ctx.Process(target=_bytes_consumer, args=(q, messages, start_event, ready_q))
    elif receive_mode == "get_into":
        consumer = ctx.Process(
            target=_get_into_consumer,
            args=(q, messages, actual_slot_size, start_event, ready_q),
        )
    elif receive_mode == "get_into_memoryview":
        consumer = ctx.Process(
            target=_get_into_memoryview_consumer,
            args=(q, messages, actual_slot_size, start_event, ready_q),
        )
    else:
        raise ValueError(f"unknown receive_mode {receive_mode}")
    producer = ctx.Process(target=_producer, args=(q, payload, messages, start_event, ready_q))

    consumer.start()
    producer.start()
    _wait_for_ready(ready_q, 2)
    started = time.perf_counter()
    start_event.set()
    producer.join()
    if producer.exitcode != 0:
        raise RuntimeError(f"producer exited with {producer.exitcode}")
    consumer.join()
    if consumer.exitcode != 0:
        raise RuntimeError(f"consumer exited with {consumer.exitcode}")
    seconds = time.perf_counter() - started

    q.close()
    ready_q.close()
    mib = (messages * payload_size) / (1024 * 1024)
    return GetIntoBenchResult(
        queue=queue_name,
        receive_mode=receive_mode,
        payload_size=payload_size,
        messages=messages,
        capacity=capacity,
        slot_size=actual_slot_size,
        seconds=seconds,
        messages_per_second=messages / seconds,
        mib_per_second=mib / seconds,
        python_version=sys.version.split()[0],
        platform=platform.platform(),
        machine=platform.machine(),
        start_method="spawn",
        fast_multiprocessing_build_profile=fast_build_profile(),
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=20_000)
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

    queue_factories = _queue_factories_for_selection(args.queue)
    receive_modes = ("bytes", "get_into", "get_into_memoryview")
    records = [
        asdict(
            _bench_mode(
                queue_name,
                queue_factory,
                mode,
                args.messages,
                args.payload_size,
                args.capacity,
                args.slot_size,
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
    print(f"{'queue':30} {'receive_mode':20} {'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}")
    for record in records:
        print(
            f"{record['queue']:30} "
            f"{record['receive_mode']:20} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
