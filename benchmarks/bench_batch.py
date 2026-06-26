from __future__ import annotations

import argparse
import array
import json
import multiprocessing as mp
import platform
import sys
import time
from dataclasses import asdict, dataclass

from fast_multiprocessing import FixedQueue, FixedSpscQueue, Queue, SpscQueue
from fast_multiprocessing import build_profile as fast_build_profile

try:
    from bench_queues import (
        _consumer,
        _load_torch_info,
        _producer,
        _wait_for_ready,
        _wait_for_start,
    )
except ModuleNotFoundError:
    from benchmarks.bench_queues import (
        _consumer,
        _load_torch_info,
        _producer,
        _wait_for_ready,
        _wait_for_start,
    )


FIXED_QUEUE_NAMES = frozenset(
    {
        "fast_multiprocessing.FixedQueue",
        "fast_multiprocessing.FixedSpscQueue",
    }
)

VARIABLE_QUEUE_NAMES = frozenset(
    {
        "fast_multiprocessing.Queue",
        "fast_multiprocessing.SpscQueue",
    }
)

FIXED_ONLY_MODES = frozenset(
    {
        "batch_from_bytes_fixed_into_lengths",
        "batch_repeated_fixed_into_lengths",
    }
)

VARIABLE_ONLY_MODES = frozenset(
    {
        "batch_from_bytes_into_count",
        "batch_from_bytes_into_lengths",
    }
)


@dataclass
class BatchBenchResult:
    queue: str
    mode: str
    topology: str
    payload_size: int
    messages: int
    producers: int
    consumers: int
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
        q.put_many(batch if n == batch_size else batch[:n])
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


def _batch_from_bytes_variable_producer(
    q,
    payload: bytes,
    count: int,
    batch_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = payload * batch_size
    payload_size = len(payload)
    remaining = count
    while remaining:
        n = min(batch_size, remaining)
        q.put_many_from_bytes(buffer, payload_size, n)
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


def _batch_into_lengths_consumer(
    q,
    count: int,
    batch_size: int,
    slot_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(batch_size * slot_size)
    lengths = array.array("Q", [0]) * batch_size
    remaining = count
    while remaining:
        copied = q.get_many_into_lengths(buffer, lengths, min(batch_size, remaining))
        remaining -= copied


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


def _batch_fixed_into_lengths_unchecked_consumer(
    q,
    count: int,
    batch_size: int,
    payload_size: int,
    start_event=None,
    ready_q=None,
) -> None:
    _wait_for_start(start_event, ready_q)
    buffer = bytearray(batch_size * payload_size)
    lengths = array.array("Q", [0]) * batch_size
    remaining = count
    while remaining:
        copied = q.get_many_fixed_into_lengths_unchecked(
            buffer,
            lengths,
            payload_size,
            min(batch_size, remaining),
        )
        remaining -= copied


def _topology_process_counts(topology: str) -> tuple[int, int]:
    if topology == "spsc":
        return 1, 1
    if topology == "mpsc":
        return 4, 1
    if topology == "mpmc":
        return 4, 4
    raise ValueError(f"unknown topology {topology}")


def _split_topology_messages(messages: int, topology: str) -> tuple[int, int, int, int]:
    producers, consumers = _topology_process_counts(topology)
    if messages % producers != 0 or messages % consumers != 0:
        raise ValueError("messages must divide evenly across producers and consumers")
    return producers, consumers, messages // producers, messages // consumers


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


def _supports_mode(queue_name: str, mode: str) -> bool:
    if mode in FIXED_ONLY_MODES:
        return queue_name in FIXED_QUEUE_NAMES
    if mode in VARIABLE_ONLY_MODES:
        return queue_name in VARIABLE_QUEUE_NAMES
    return True


def _bench_mode(
    queue_name: str,
    queue_factory,
    mode: str,
    topology: str,
    messages: int,
    payload_size: int,
    batch_size: int,
    capacity: int,
    slot_size: int,
    producer_claim_limit: int | None,
) -> BatchBenchResult:
    producers, consumers, per_producer, per_consumer = _split_topology_messages(
        messages,
        topology,
    )
    ctx = mp.get_context("spawn")
    q = queue_factory(capacity, slot_size, payload_size, producer_claim_limit)
    actual_slot_size = int(getattr(q, "slot_size", slot_size))
    payload = b"x" * payload_size
    start_event = ctx.Event()
    ready_q = ctx.Queue()

    if mode == "single":
        producer_target = _producer
        producer_args = (q, payload, per_producer, start_event, ready_q)
        consumer_target = _consumer
        consumer_args = (q, per_consumer, start_event, ready_q)
    elif mode == "batch":
        producer_target = _batch_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_consumer
        consumer_args = (q, per_consumer, batch_size, start_event, ready_q)
    elif mode == "batch_into":
        producer_target = _batch_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_into_lengths":
        producer_target = _batch_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_lengths_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_into_count":
        producer_target = _batch_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_count_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_repeated_into_lengths":
        producer_target = _batch_repeated_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_lengths_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_repeated_into_count":
        producer_target = _batch_repeated_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_count_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_from_into_count":
        producer_target = _batch_from_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_count_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_from_into_lengths":
        producer_target = _batch_from_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_lengths_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_from_bytes_into_count":
        producer_target = _batch_from_bytes_variable_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_count_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_from_bytes_into_lengths":
        producer_target = _batch_from_bytes_variable_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_lengths_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_from_bytes_fixed_into_lengths_unchecked":
        producer_target = (
            _batch_from_bytes_producer
            if queue_name in FIXED_QUEUE_NAMES
            else _batch_from_bytes_variable_producer
        )
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_fixed_into_lengths_unchecked_consumer
        consumer_args = (q, per_consumer, batch_size, payload_size, start_event, ready_q)
    elif mode == "batch_from_packed_into_count":
        producer_target = _batch_from_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_packed_into_count_consumer
        consumer_args = (q, per_consumer, batch_size, payload_size, start_event, ready_q)
    elif mode == "batch_from_fixed_into_count_unchecked":
        producer_target = _batch_from_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_fixed_into_count_unchecked_consumer
        consumer_args = (q, per_consumer, batch_size, payload_size, start_event, ready_q)
    elif mode == "batch_from_bytes_fixed_into_count_unchecked":
        producer_target = (
            _batch_from_bytes_producer
            if queue_name in FIXED_QUEUE_NAMES
            else _batch_from_bytes_variable_producer
        )
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_fixed_into_count_unchecked_consumer
        consumer_args = (q, per_consumer, batch_size, payload_size, start_event, ready_q)
    elif mode == "batch_from_bytes_fixed_into_lengths":
        producer_target = _batch_from_bytes_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_lengths_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    elif mode == "batch_repeated_fixed_into_count_unchecked":
        producer_target = _batch_repeated_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_fixed_into_count_unchecked_consumer
        consumer_args = (q, per_consumer, batch_size, payload_size, start_event, ready_q)
    elif mode == "batch_repeated_fixed_into_lengths_unchecked":
        producer_target = _batch_repeated_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_fixed_into_lengths_unchecked_consumer
        consumer_args = (q, per_consumer, batch_size, payload_size, start_event, ready_q)
    elif mode == "batch_repeated_fixed_into_lengths":
        producer_target = _batch_repeated_producer
        producer_args = (q, payload, per_producer, batch_size, start_event, ready_q)
        consumer_target = _batch_into_lengths_consumer
        consumer_args = (q, per_consumer, batch_size, actual_slot_size, start_event, ready_q)
    else:
        raise ValueError(f"unknown mode {mode}")

    consumer_processes = [
        ctx.Process(target=consumer_target, args=consumer_args) for _ in range(consumers)
    ]
    producer_processes = [
        ctx.Process(target=producer_target, args=producer_args) for _ in range(producers)
    ]

    for process in consumer_processes:
        process.start()
    for process in producer_processes:
        process.start()
    _wait_for_ready(ready_q, len(consumer_processes) + len(producer_processes))
    started = time.perf_counter()
    start_event.set()
    for process_index, process in enumerate(producer_processes):
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"producer {process_index} exited with {process.exitcode}")
    for process_index, process in enumerate(consumer_processes):
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"consumer {process_index} exited with {process.exitcode}")
    seconds = time.perf_counter() - started

    q.close()
    ready_q.close()
    mib = (messages * payload_size) / (1024 * 1024)
    return BatchBenchResult(
        queue=queue_name,
        mode=mode,
        topology=topology,
        payload_size=payload_size,
        messages=messages,
        producers=producers,
        consumers=consumers,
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


def _bench_torch_baseline(
    topology: str,
    messages: int,
    payload_size: int,
    batch_size: int,
    capacity: int,
    slot_size: int,
) -> BatchBenchResult | None:
    torch_queue, _torch_version = _load_torch_info()
    if torch_queue is None:
        return None

    def queue_factory(_capacity, _slot_size, _payload_size, _producer_claim_limit):
        return torch_queue(maxsize=capacity)

    record = _bench_mode(
        "torch.multiprocessing.Queue",
        queue_factory,
        "single",
        topology,
        messages,
        payload_size,
        batch_size,
        capacity,
        slot_size,
        None,
    )
    record.mode = "single_reference"
    return record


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
    parser.add_argument("--topology", choices=["spsc", "mpsc", "mpmc"], default="spsc")
    parser.add_argument(
        "--mode",
        choices=[
            "all",
            "single",
            "batch",
            "batch_into",
            "batch_into_lengths",
            "batch_into_count",
            "batch_repeated_into_lengths",
            "batch_repeated_into_count",
            "batch_from_into_count",
            "batch_from_into_lengths",
            "batch_from_bytes_into_count",
            "batch_from_bytes_into_lengths",
            "batch_from_bytes_fixed_into_lengths_unchecked",
            "batch_from_packed_into_count",
            "batch_from_fixed_into_count_unchecked",
            "batch_from_bytes_fixed_into_count_unchecked",
            "batch_from_bytes_fixed_into_lengths",
            "batch_repeated_fixed_into_lengths",
            "batch_repeated_fixed_into_count_unchecked",
            "batch_repeated_fixed_into_lengths_unchecked",
        ],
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

    queue_factories = _queue_factories_for_selection(args.queue, args.topology)

    modes = [
        "single",
        "batch",
        "batch_into",
        "batch_into_lengths",
        "batch_into_count",
        "batch_repeated_into_lengths",
        "batch_repeated_into_count",
        "batch_from_into_count",
        "batch_from_into_lengths",
        "batch_from_bytes_into_count",
        "batch_from_bytes_into_lengths",
        "batch_from_bytes_fixed_into_lengths_unchecked",
        "batch_from_packed_into_count",
        "batch_from_fixed_into_count_unchecked",
        "batch_from_bytes_fixed_into_count_unchecked",
        "batch_from_bytes_fixed_into_lengths",
        "batch_repeated_fixed_into_lengths",
        "batch_repeated_fixed_into_count_unchecked",
        "batch_repeated_fixed_into_lengths_unchecked",
    ]
    if args.mode != "all":
        modes = [args.mode]

    records = [
        asdict(
            _bench_mode(
                queue_name,
                queue_factory,
                mode,
                args.topology,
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
        if _supports_mode(queue_name, mode)
    ]
    if args.mode != "all" and not records:
        raise ValueError(f"mode {args.mode} is not supported for queue {args.queue}")
    if args.include_torch_baseline:
        torch_record = _bench_torch_baseline(
            args.topology,
            args.messages,
            args.payload_size,
            args.batch_size,
            args.capacity,
            slot_size,
        )
        if torch_record is not None:
            records.append(asdict(torch_record))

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
