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

The first Rust shared-memory queue milestone passes correctness tests and beats the selected local baseline in `benchmarks/results/local-baseline.json`. Torch was not installed in the local benchmark environment, so the current recorded speed gate compares against the fastest available Python multiprocessing queue baseline.
