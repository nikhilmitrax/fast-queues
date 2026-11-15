from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from benchmarks._common import parse_pin_cpus, resolve_duration_and_messages  # noqa: E402
from benchmarks.bench_batch import _bench_mode  # noqa: E402
from fast_multiprocessing import FixedSpscQueue  # noqa: E402

SWEEP_MODES = (
    "packed",
    "packed_unchecked",
    "packed_lengths",
    "packed_buffer",
)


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


def _parse_modes(value: str) -> list[str]:
    modes = []
    for part in value.split(","):
        mode = part.strip()
        if not mode:
            continue
        if mode == "all":
            return list(SWEEP_MODES)
        if mode not in SWEEP_MODES:
            raise ValueError(f"unknown mode {mode}")
        modes.append(mode)
    if not modes:
        raise ValueError("modes must include at least one value")
    return modes


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=None)
    parser.add_argument("--min-duration", type=float, default=None)
    parser.add_argument("--warmup-messages", type=int, default=None)
    parser.add_argument("--pin-cpus", type=str, default=None)
    parser.add_argument("--payload-size", type=int, default=64)
    parser.add_argument("--capacities", default="4096,8192,16384")
    parser.add_argument("--batch-sizes", default="512,1024,2048,4096")
    parser.add_argument(
        "--mode",
        choices=SWEEP_MODES,
        default="packed",
    )
    parser.add_argument(
        "--modes",
        help="comma-separated sweep modes, or all",
    )
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    if args.payload_size <= 0:
        raise ValueError("payload_size must be greater than 0")

    explicit_messages, min_duration = resolve_duration_and_messages(
        args.messages,
        args.min_duration,
        default_min_duration=0.5,
    )
    pinned_cpus = parse_pin_cpus(args.pin_cpus)

    capacities = _parse_int_list(args.capacities, "capacities")
    batch_sizes = _parse_int_list(args.batch_sizes, "batch_sizes")
    modes = _parse_modes(args.modes) if args.modes is not None else [args.mode]
    records = [
        asdict(
            _bench_mode(
                "fast_multiprocessing.FixedSpscQueue",
                lambda capacity, slot_size, payload_size, producer_claim_limit: FixedSpscQueue(
                    capacity=capacity,
                    record_size=payload_size,
                ),
                mode,
                "spsc",
                explicit_messages,
                args.payload_size,
                batch_size,
                capacity,
                args.payload_size,
                None,
                min_duration=min_duration,
                explicit_warmup=args.warmup_messages,
                pinned_cpus=pinned_cpus,
            )
        )
        for mode in modes
        for capacity in capacities
        for batch_size in batch_sizes
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(
        f"{'mode':20} {'capacity':>10} {'batch':>8} {'msgs/s':>14} "
        f"{'GiB/s':>8} {'seconds':>10}"
    )
    for record in records:
        print(
            f"{record['mode']:20} "
            f"{record['capacity']:10} "
            f"{record['batch_size']:8} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['gib_per_second']:8.3f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
