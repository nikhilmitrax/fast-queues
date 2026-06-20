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
    from bench_queues import _consumer, _producer, _wait_for_ready, _wait_for_start
except ModuleNotFoundError:
    from benchmarks.bench_queues import _consumer, _producer, _wait_for_ready, _wait_for_start


@dataclass
class PutFromBenchResult:
    queue: str
    send_mode: str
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


def _bench_mode(
    send_mode: str,
    messages: int,
    payload_size: int,
    capacity: int,
    slot_size: int,
) -> PutFromBenchResult:
    ctx = mp.get_context("spawn")
    q = Queue(capacity=capacity, slot_size=slot_size)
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
        queue="fast_multiprocessing.Queue",
        send_mode=send_mode,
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
        for mode in ("bytes", "bytes_from_reusable", "put_from")
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(f"{'send_mode':20} {'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}")
    for record in records:
        print(
            f"{record['send_mode']:20} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
