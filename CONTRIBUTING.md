# Contributing

Contributions should preserve queue correctness first and provide measurement
evidence for performance-sensitive changes.

## Development Setup

Requirements:

- macOS 11 or newer on Apple Silicon
- CPython 3.11-3.14
- a current stable Rust toolchain

Create an editable release build:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install maturin
python -m maturin develop --release
```

## Correctness Gates

Run these before submitting a change:

```bash
cargo fmt --check
cargo test -- --nocapture
python -m unittest discover -s tests -p 'test*.py' -v
```

The test suite creates POSIX shared-memory regions and spawned child processes.
Run it in an environment that permits both.

Changes to hot paths should add focused behavior coverage and, where relevant,
a source-level regression guard in `tests/test_source_fast_paths.py`.

## Performance Changes

Build the native extension in release mode and verify it before benchmarking:

```python
from fast_multiprocessing import build_profile

assert build_profile() == "release"
```

Use the ready/start-gated benchmark harness under `benchmarks/`.
Record:

- the exact command and commit;
- Python, Torch, OS, and architecture versions;
- topology, process counts, payload size, capacity, and batch size;
- multiple repetitions for noisy or contended runs;
- both improvements and regressions across affected queue families.

Store durable benchmark output under `benchmarks/results/` and update
its README when adding a new artifact. Do not replace broad behavior with a
faster special case unless the public contract remains explicit and tested.

## Change Scope

Keep changes focused. Avoid unrelated formatting, generated binaries, local
virtual environments, and benchmark caches. Update the README or usage guide
when changing public APIs, buffer layouts, lifecycle behavior, supported
platforms, or recommended tuning.
