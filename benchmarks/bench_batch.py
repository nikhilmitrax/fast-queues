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
class BatchBenchResult:
    queue: str
    mode: str
    payload_size: int
    messages: int
    batch_size: int
    capacity: int
    slot_size: int
    producer_claim_limit: int | None
    seconds: float
    messages_per_second: float
    mib_per_second: float
    python_version: str
    platform: str
    machine: str
    start_method: str
    fast_multiprocessing_build_profile: str


def _batch_producer(
    q,
    payload: bytes,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    batch = [payload] * batch_size
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many(batch[:n])
        remaining -= n


def _batch_from_producer(
    q,
    payload: bytes,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = payload * batch_size
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_from(buffer, len(payload), n)
        remaining -= n


def _batch_from_bytes_producer(
    q,
    payload: bytes,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = payload * batch_size
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_from_bytes(buffer, n)
        remaining -= n


def _batch_repeated_producer(
    q,
    payload: bytes,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_repeated(payload, n)
        remaining -= n


def _batch_consumer(
    q,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    remaining = count
    while remaining:
        messages = q.get_many(min(batch_size, remaining))
        remaining -= len(messages)


def _batch_into_consumer(
    q,
    count: int,
    batch_size: int,
    slot_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(batch_size * slot_size)
    remaining = count
    while remaining:
        lengths = q.get_many_into(buffer, min(batch_size, remaining))
        remaining -= len(lengths)


def _batch_into_count_consumer(
    q,
    count: int,
    batch_size: int,
    slot_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(batch_size * slot_size)
    remaining = count
    while remaining:
        copied = q.get_many_into_count(buffer, min(batch_size, remaining))
        remaining -= copied


def _batch_packed_into_count_consumer(
    q,
    count: int,
    batch_size: int,
    payload_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(batch_size * payload_size)
    remaining = count
    while remaining:
        copied = q.get_many_into_packed_count(
            buffer,
            payload_size,
            min(batch_size, remaining),
        )
        remaining -= copied


def _batch_fixed_into_count_unchecked_consumer(
    q,
    count: int,
    batch_size: int,
    payload_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(batch_size * payload_size)
    remaining = count
    while remaining:
        copied = q.get_many_fixed_into_count_unchecked(
            buffer,
            payload_size,
            min(batch_size, remaining),
        )
        remaining -= copied


def _bench_mode(
    queue_name: str,
    queue_factory,
    mode: str,
    messages: int,
    payload_size: int,
    batch_size: int,
    capacity: int,
    slot_size: int,
    producer_claim_limit: int | None,
) -> BatchBenchResult:
    ctx = mp.get_context("spawn")
    q = queue_factory(capacity, slot_size, payload_size, producer_claim_limit)
    actual_slot_size = int(getattr(q, "slot_size", slot_size))
    payload = b"x" * payload_size
    start_event = ctx.Event()
    ready_q = ctx.Queue()

    if mode == "single":
        producer = ctx.Process(target=_producer, args=(q, payload, messages, start_event, ready_q))
        consumer = ctx.Process(target=_consumer, args=(q, messages, start_event, ready_q))
    elif mode == "batch":
        producer = ctx.Process(
            target=_batch_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_consumer,
            args=(q, messages, batch_size, start_event, ready_q),
        )
    elif mode == "batch_into":
        producer = ctx.Process(
            target=_batch_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_into_consumer,
            args=(q, messages, batch_size, actual_slot_size, start_event, ready_q),
        )
    elif mode == "batch_into_count":
        producer = ctx.Process(
            target=_batch_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_into_count_consumer,
            args=(q, messages, batch_size, actual_slot_size, start_event, ready_q),
        )
    elif mode == "batch_repeated_into_count":
        producer = ctx.Process(
            target=_batch_repeated_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_into_count_consumer,
            args=(q, messages, batch_size, actual_slot_size, start_event, ready_q),
        )
    elif mode == "batch_from_into_count":
        producer = ctx.Process(
            target=_batch_from_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_into_count_consumer,
            args=(q, messages, batch_size, actual_slot_size, start_event, ready_q),
        )
    elif mode == "batch_from_packed_into_count":
        producer = ctx.Process(
            target=_batch_from_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_packed_into_count_consumer,
            args=(q, messages, batch_size, payload_size, start_event, ready_q),
        )
    elif mode == "batch_from_fixed_into_count_unchecked":
        producer = ctx.Process(
            target=_batch_from_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_fixed_into_count_unchecked_consumer,
            args=(q, messages, batch_size, payload_size, start_event, ready_q),
        )
    elif mode == "batch_from_bytes_fixed_into_count_unchecked":
        producer = ctx.Process(
            target=_batch_from_bytes_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_fixed_into_count_unchecked_consumer,
            args=(q, messages, batch_size, payload_size, start_event, ready_q),
        )
    elif mode == "batch_repeated_fixed_into_count_unchecked":
        producer = ctx.Process(
            target=_batch_repeated_producer,
            args=(q, payload, messages, batch_size, start_event, ready_q),
        )
        consumer = ctx.Process(
            target=_batch_fixed_into_count_unchecked_consumer,
            args=(q, messages, batch_size, payload_size, start_event, ready_q),
        )
    else:
        raise ValueError(f"unknown mode {mode}")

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
    return BatchBenchResult(
        queue=queue_name,
        mode=mode,
        payload_size=payload_size,
        messages=messages,
        batch_size=batch_size,
        capacity=capacity,
        slot_size=actual_slot_size,
        producer_claim_limit=producer_claim_limit,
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
    parser.add_argument("--messages", type=int, default=100_000)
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
    parser.add_argument(
        "--mode",
        choices=[
            "all",
            "single",
            "batch",
            "batch_into",
            "batch_into_count",
            "batch_repeated_into_count",
            "batch_from_into_count",
            "batch_from_packed_into_count",
            "batch_from_fixed_into_count_unchecked",
            "batch_from_bytes_fixed_into_count_unchecked",
            "batch_repeated_fixed_into_count_unchecked",
        ],
        default="all",
    )
    parser.add_argument("--json-only", action="store_true")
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

    queue_factories = [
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
    if args.queue == "queue":
        queue_factories = [
            (
                "fast_multiprocessing.Queue",
                lambda capacity, slot_size, payload_size, producer_claim_limit: Queue(
                    capacity=capacity,
                    slot_size=slot_size,
                    producer_claim_limit=producer_claim_limit,
                ),
                True,
            )
        ]
    elif args.queue == "spsc":
        queue_factories = [
            (
                "fast_multiprocessing.SpscQueue",
                lambda capacity, slot_size, payload_size, producer_claim_limit: SpscQueue(
                    capacity=capacity,
                    slot_size=slot_size,
                ),
                False,
            )
        ]
    elif args.queue == "fixed-queue":
        queue_factories = [
            (
                "fast_multiprocessing.FixedQueue",
                lambda capacity, slot_size, payload_size, producer_claim_limit: FixedQueue(
                    capacity=capacity,
                    record_size=payload_size,
                    producer_claim_limit=producer_claim_limit,
                ),
                True,
            )
        ]
    elif args.queue == "fixed-spsc":
        queue_factories = [
            (
                "fast_multiprocessing.FixedSpscQueue",
                lambda capacity, slot_size, payload_size, producer_claim_limit: FixedSpscQueue(
                    capacity=capacity,
                    record_size=payload_size,
                ),
                False,
            )
        ]

    modes = [
        "single",
        "batch",
        "batch_into",
        "batch_into_count",
        "batch_repeated_into_count",
        "batch_from_into_count",
        "batch_from_packed_into_count",
        "batch_from_fixed_into_count_unchecked",
        "batch_from_bytes_fixed_into_count_unchecked",
        "batch_repeated_fixed_into_count_unchecked",
    ]
    if args.mode != "all":
        modes = [args.mode]

    def supports_mode(queue_name: str, mode: str) -> bool:
        if mode in {
            "batch_from_bytes_fixed_into_count_unchecked",
            "batch_repeated_fixed_into_count_unchecked",
        }:
            return queue_name in {
                "fast_multiprocessing.FixedQueue",
                "fast_multiprocessing.FixedSpscQueue",
            }
        return True

    records = [
        asdict(
            _bench_mode(
                queue_name,
                queue_factory,
                mode,
                args.messages,
                args.payload_size,
                args.batch_size,
                args.capacity,
                slot_size,
                args.producer_claim_limit if supports_claim_limit else None,
            )
        )
        for queue_name, queue_factory, supports_claim_limit in queue_factories
        for mode in modes
        if supports_mode(queue_name, mode)
    ]
    if args.mode != "all" and not records:
        raise ValueError(f"mode {args.mode} is not supported for queue {args.queue}")

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(f"{'mode':30} {'batch':>8} {'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}")
    for record in records:
        print(
            f"{record['mode']:30} "
            f"{record['batch_size']:8} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
