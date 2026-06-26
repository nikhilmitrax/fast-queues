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
    from bench_queues import _consumer, _producer, _wait_for_ready, _wait_for_start
except ModuleNotFoundError:
    from benchmarks.bench_queues import _consumer, _producer, _wait_for_ready, _wait_for_start


@dataclass
class PutFromBenchResult:
    queue: str
    send_mode: str
    payload_size: int
    messages: int
    batch_size: int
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

FIXED_QUEUE_NAMES = frozenset(
    {
        "fast_multiprocessing.FixedQueue",
        "fast_multiprocessing.FixedSpscQueue",
    }
)

def _queue_factories_for_selection(queue_selection: str):
    try:
        return QUEUE_FACTORIES[queue_selection]
    except KeyError as exc:
        raise ValueError(f"unknown queue {queue_selection}") from exc


def _supports_send_mode(queue_name: str, send_mode: str) -> bool:
    return True


def _stamp_payload(payload: bytearray, value: int) -> None:
    if len(payload) >= 8:
        payload[:8] = value.to_bytes(8, "little")
    elif payload:
        payload[0] = value & 0xFF


def _bytes_from_reusable_producer(
    q,
    payload_size: int,
    count: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    payload = bytearray(b"x" * payload_size)
    for index in range(count):
        _stamp_payload(payload, index)
        q.put(bytes(payload))


def _put_from_producer(
    q,
    payload_size: int,
    count: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    payload = bytearray(b"x" * payload_size)
    for index in range(count):
        _stamp_payload(payload, index)
        q.put_from(payload)


def _put_many_from_producer(
    q,
    payload_size: int,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(b"x" * (payload_size * batch_size))
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_from(buffer, payload_size, n)
        remaining -= n


def _put_many_from_bytes_producer(
    q,
    payload_size: int,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = b"x" * (payload_size * batch_size)
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_from_bytes(buffer, payload_size, n)
        remaining -= n


def _put_many_from_bytes_fixed_producer(
    q,
    payload_size: int,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = b"x" * (payload_size * batch_size)
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_from_bytes(buffer, n)
        remaining -= n


def _put_many_repeated_producer(
    q,
    payload_size: int,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    payload = b"x" * payload_size
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_repeated(payload, n)
        remaining -= n


def _bench_mode(
    queue_name: str,
    queue_factory,
    send_mode: str,
    messages: int,
    payload_size: int,
    capacity: int,
    slot_size: int,
    batch_size: int,
) -> PutFromBenchResult:
    ctx = mp.get_context("spawn")
    q = queue_factory(capacity, slot_size, payload_size)
    start_event = ctx.Event()
    ready_q = ctx.Queue()

    if send_mode == "bytes":
        payload = b"x" * payload_size
        producer = ctx.Process(target=_producer, args=(q, payload, messages, start_event, ready_q))
    elif send_mode == "bytes_from_reusable":
        producer = ctx.Process(
            target=_bytes_from_reusable_producer,
            args=(q, payload_size, messages, start_event, ready_q),
        )
    elif send_mode == "put_from":
        producer = ctx.Process(
            target=_put_from_producer,
            args=(q, payload_size, messages, start_event, ready_q),
        )
    elif send_mode == "put_many_from":
        producer = ctx.Process(
            target=_put_many_from_producer,
            args=(q, payload_size, messages, batch_size, start_event, ready_q),
        )
    elif send_mode == "put_many_from_bytes":
        target = (
            _put_many_from_bytes_fixed_producer
            if queue_name in FIXED_QUEUE_NAMES
            else _put_many_from_bytes_producer
        )
        producer = ctx.Process(
            target=target,
            args=(q, payload_size, messages, batch_size, start_event, ready_q),
        )
    elif send_mode == "put_many_repeated":
        producer = ctx.Process(
            target=_put_many_repeated_producer,
            args=(q, payload_size, messages, batch_size, start_event, ready_q),
        )
    else:
        raise ValueError(f"unknown send_mode {send_mode}")

    consumer = ctx.Process(target=_consumer, args=(q, messages, start_event, ready_q))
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
    return PutFromBenchResult(
        queue=queue_name,
        send_mode=send_mode,
        payload_size=payload_size,
        messages=messages,
        batch_size=batch_size,
        capacity=capacity,
        slot_size=slot_size,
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
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument(
        "--queue",
        choices=["all", "queue", "spsc", "fixed-queue", "fixed-spsc"],
        default="all",
    )
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    if args.batch_size <= 0:
        raise ValueError("batch_size must be greater than 0")

    send_modes = (
        "bytes",
        "bytes_from_reusable",
        "put_from",
        "put_many_from",
        "put_many_from_bytes",
        "put_many_repeated",
    )
    queue_factories = _queue_factories_for_selection(args.queue)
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
                args.batch_size,
            )
        )
        for queue_name, queue_factory in queue_factories
        for mode in send_modes
        if _supports_send_mode(queue_name, mode)
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'queue':30} {'send_mode':20} {'batch':>8} "
        f"{'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}"
    )
    for record in records:
        print(
            f"{record['queue']:30} "
            f"{record['send_mode']:20} "
            f"{record['batch_size']:8} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
