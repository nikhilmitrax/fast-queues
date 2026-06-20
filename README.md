# fast-multiprocessing

Rust-backed multiprocessing primitives for local Python processes.

## Development

Install the editable package:

```bash
python3 -m pip install -e .
```

For performance work, install the optimized native extension:

```bash
python3 -m maturin develop --release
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

Run the reusable receive-buffer benchmark:

```bash
python3 benchmarks/bench_get_into.py --messages 4000 --payload-size 65536 --capacity 256 --slot-size 65536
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

The first Rust shared-memory queue milestone passes correctness tests and beats `torch.multiprocessing.Queue` in `benchmarks/results/local-baseline.json`. The benchmark harness starts timed throughput only after worker processes report ready, so process spawn overhead is excluded from the queue throughput window. The current recorded SPSC 64-byte baseline uses a release Rust build and Torch `2.12.1`, measuring `fast_multiprocessing.Queue` at about 6.88x the Torch queue throughput, with ping-pong round-trip p50 around 0.71 us versus Torch around 27-30 us and round-trip p99 around 5.00 us versus Torch around 70.29 us.

Sequential topology runs in `benchmarks/results/local-spsc-64b.json`, `benchmarks/results/local-mpsc-64b.json`, and `benchmarks/results/local-mpmc-64b.json` show the fast queue ahead of Torch for 64-byte messages across SPSC, MPSC, and MPMC workloads. On this machine, the recorded release-build gated-throughput ratios are about 12.52x, 17.07x, and 12.39x respectively, and the fast queue's recorded round-trip p99 is about 3.4-4.5 us versus Torch at about 56-66 us.

The recorded SPSC payload sweep in `benchmarks/results/local-spsc-payload-sweep.json` shows the fast queue ahead of Torch from 8-byte messages through 64 KiB messages. The 64 KiB run records about 19.2 GiB/s for `fast_multiprocessing.Queue` versus about 3.1 GiB/s for Torch, with round-trip p50 around 4.29 us and p99 around 34.75 us.

For consumers that can reuse a receive buffer, `Queue.get_into(bytearray)` avoids allocating a new Python `bytes` object for each message and returns the payload length. In `benchmarks/results/local-get-into-64k.json`, the 64 KiB SPSC run records about 20.3 GiB/s with `get_into` versus about 16.6 GiB/s with normal `get()`.
