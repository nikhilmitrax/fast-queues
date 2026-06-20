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

The first Rust shared-memory queue milestone passes correctness tests and beats `torch.multiprocessing.Queue` in `benchmarks/results/local-baseline.json`. The current recorded SPSC 64-byte workload uses Torch `2.12.1` and measures `fast_multiprocessing.Queue` at about 1.78x the Torch queue throughput, with saturated p50 residence latency around 806 us versus Torch around 4943 us and ping-pong round-trip p50 around 1.21 us versus Torch around 32.21 us.

Sequential topology runs in `benchmarks/results/local-spsc-64b.json`, `benchmarks/results/local-mpsc-64b.json`, and `benchmarks/results/local-mpmc-64b.json` show the fast queue ahead of Torch for 64-byte messages across SPSC, MPSC, and MPMC workloads. On this machine, the recorded throughput ratios are about 3.08x, 3.40x, and 3.14x respectively. The next measured latency target is reducing round-trip p99 tail latency while preserving throughput.
