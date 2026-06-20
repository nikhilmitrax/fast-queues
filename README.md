# fast-multiprocessing

Rust-backed multiprocessing primitives for local Python processes.

## Development

Install the editable package:

```bash
python3 -m pip install -e .
```

Run tests:

```bash
python3 -m unittest discover -v
```

## Benchmarks

Run a small SPSC benchmark:

```bash
python3 benchmarks/bench_queues.py --messages 100000 --payload-size 1024 --capacity 4096 --slot-size 4096 --topology spsc
```

Run all correctness tests:

```bash
python3 -m unittest discover -s tests -p 'test*.py' -v
cargo test -- --nocapture
```

## Local Performance Evidence

Generate the local baseline JSON:

```bash
python3 benchmarks/bench_queues.py --messages 10000 --payload-size 64 --capacity 1024 --slot-size 1024 --topology spsc --json-only > benchmarks/results/local-baseline.json
```

Inspect relative throughput:

```bash
python3 - <<'PY'
import json
from pathlib import Path
records = json.loads(Path("benchmarks/results/local-baseline.json").read_text())
for record in records:
    print(record["queue"], int(record["messages_per_second"]), "msgs/s", round(record["mib_per_second"], 2), "MiB/s")
PY
```

## Current Milestone Status

The first Rust shared-memory queue milestone passes correctness tests and beats `torch.multiprocessing.Queue` in `benchmarks/results/local-baseline.json`. The current recorded SPSC 64-byte baseline uses Torch `2.12.1` and measures `fast_multiprocessing.Queue` at about 1.76x the Torch queue throughput, with saturated p50 residence latency around 594 us versus Torch around 5004 us, ping-pong round-trip p50 around 1.13 us versus Torch around 27.63 us, and round-trip p99 around 5.58 us versus Torch around 80.67 us.

Sequential topology runs in `benchmarks/results/local-spsc-64b.json`, `benchmarks/results/local-mpsc-64b.json`, and `benchmarks/results/local-mpmc-64b.json` show the fast queue ahead of Torch for 64-byte messages across SPSC, MPSC, and MPMC workloads. On this machine, the recorded throughput ratios are about 2.29x, 3.60x, and 3.56x respectively, and the fast queue's recorded round-trip p99 is about 4.7-7.3 us versus Torch at about 63.5-86.7 us.

The recorded SPSC payload sweep in `benchmarks/results/local-spsc-payload-sweep.json` shows the fast queue ahead of Torch from 8-byte messages through 64 KiB messages. The 64 KiB run records about 4.8 GiB/s for `fast_multiprocessing.Queue` versus about 1.8 GiB/s for Torch, with round-trip p50 around 5.33 us and p99 around 30.42 us.
