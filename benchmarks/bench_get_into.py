from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import sys
import time
from dataclasses import asdict, dataclass

from fast_multiprocessing import Queue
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
    receive_mode: str,
    messages: int,
    payload_size: int,
    capacity: int,
    slot_size: int,
) -> GetIntoBenchResult:
    ctx = mp.get_context("spawn")
    q = Queue(capacity=capacity, slot_size=slot_size)
    payload = b"x" * payload_size
    start_event = ctx.Event()
    ready_q = ctx.Queue()

    if receive_mode == "bytes":
        consumer = ctx.Process(target=_bytes_consumer, args=(q, messages, start_event, ready_q))
    elif receive_mode == "get_into":
        consumer = ctx.Process(
            target=_get_into_consumer,
            args=(q, messages, slot_size, start_event, ready_q),
        )
    elif receive_mode == "get_into_memoryview":
        consumer = ctx.Process(
            target=_get_into_memoryview_consumer,
            args=(q, messages, slot_size, start_event, ready_q),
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
        queue="fast_multiprocessing.Queue",
        receive_mode=receive_mode,
        payload_size=payload_size,
        messages=messages,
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
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    records = [
        asdict(
            _bench_mode(
                mode,
                args.messages,
                args.payload_size,
                args.capacity,
                args.slot_size,
            )
        )
        for mode in ("bytes", "get_into", "get_into_memoryview")
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(f"{'receive_mode':14} {'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}")
    for record in records:
        print(
            f"{record['receive_mode']:14} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
