from __future__ import annotations

import argparse
import json
from dataclasses import asdict

from fast_multiprocessing import FixedSpscQueue

try:
    from bench_batch import _bench_mode
except ModuleNotFoundError:
    from benchmarks.bench_batch import _bench_mode


def _parse_int_list(value: str, name: str) -> list[int]:
    out = []
    for part in value.split(","):
        part = part.strip()
        if not part:
            continue
        item = int(part)
        if item <= 0:
            raise ValueError(f"{name} values must be greater than 0")
        out.append(item)
    if not out:
        raise ValueError(f"{name} must include at least one value")
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=10_000_000)
    parser.add_argument("--payload-size", type=int, default=64)
    parser.add_argument("--capacities", default="4096,8192,16384")
    parser.add_argument("--batch-sizes", default="512,1024,2048,4096")
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    if args.messages <= 0:
        raise ValueError("messages must be greater than 0")
    if args.payload_size <= 0:
        raise ValueError("payload_size must be greater than 0")

    capacities = _parse_int_list(args.capacities, "capacities")
    batch_sizes = _parse_int_list(args.batch_sizes, "batch_sizes")
    records = [
        asdict(
            _bench_mode(
                "fast_multiprocessing.FixedSpscQueue",
                lambda capacity, slot_size, payload_size, producer_claim_limit: FixedSpscQueue(
                    capacity=capacity,
                    record_size=payload_size,
                ),
                "batch_from_fixed_into_count_unchecked",
                args.messages,
                args.payload_size,
                batch_size,
                capacity,
                args.payload_size,
                None,
            )
        )
        for capacity in capacities
        for batch_size in batch_sizes
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(f"{'capacity':>10} {'batch':>8} {'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}")
    for record in records:
        print(
            f"{record['capacity']:10} "
            f"{record['batch_size']:8} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
