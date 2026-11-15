# Contributing

Contributions should prioritize memory safety and concurrency correctness first,
and back performance changes with reproducible measurements.

## Development Setup

Supported development environments:

- Linux `x86_64` (glibc 2.28+) or macOS 11+ on Apple Silicon (`arm64`)
- CPython 3.11-3.14
- Stable Rust toolchain (`rustfmt`, `clippy`)

Create an editable release build with development and verification tools:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install --group dev
python -m maturin develop --release --locked
```

> **Toolchain note:** On machines where `+nightly` is the default `rustup`
> toolchain, always invoke Cargo with explicit `+stable` for standard builds,
> clippy, tests, and Loom, and `+nightly` for Miri.

## 7-Layer Verification Architecture

`fast-multiprocessing` uses a seven-layer verification stack covering Rust
memory safety, atomic concurrency, Python runtime contracts, static typing,
documentation, and release packaging:

1. **Formatting & lints (`cargo fmt`, `cargo clippy`)**: Enforces formatting and
   zero warnings across all targets for both default features (`python`) and
   pure-Rust `--no-default-features` builds.
2. **Rust unit & regression suite (`cargo test`)**: Validates ring invariants,
   virtual mirror aliasing, cache-line layouts, kernel parking/wakeup, and
   forced-interleaving regression probes.
3. **Undefined-behavior verification (`cargo +nightly miri test`)**: Runs
   pure-Rust core tests (`--no-default-features`) under Miri to catch aliasing,
   out-of-bounds pointer arithmetic, and uninitialized-memory UB.
4. **Concurrency interleaving model checking (`loom`)**: Exhaustively explores
   atomic orderings in core ring and wait state machines under
   `RUSTFLAGS="--cfg loom"` (`--no-default-features`).
5. **Python contract, property, process & signal tests (`pytest` + Hypothesis)**:
   Exercises `spawn` / `forkserver` / `fork` process sharing, `SIGINT` signal
   interruption during blocked kernel waits, zero-copy `memoryview` slot claims,
   `ObjectQueue` out-of-band buffers, and Hypothesis state-machine/property
   fuzzing (`fast`, `ci`, and `deep` profiles).
6. **Typing, stub parity & executable docs (`mypy.stubtest`, `mypy --strict`)**:
   Verifies `python/fast_multiprocessing/_rust.pyi` matches the compiled
   extension, checks strict static typing across the public API, and executes
   Python snippets from `README.md` and `docs/usage.md`.
7. **Packaging, release validation & mutation testing (`maturin`, `check_release.py`, `cargo-mutants`)**:
   Builds wheels and sdists, checks wheel ELF/Mach-O headers and zero runtime
   `Requires-Dist` metadata, and runs weekly mutation testing on core Rust code.

### Cargo Feature Flags

- `default = ["python"]`: Enables PyO3 bindings (`dep:pyo3`) for building and
  testing the Python extension.
- `extension-module`: Enables `pyo3/extension-module` (passed automatically by
  `maturin` when building Python wheels).
- `--no-default-features`: Disables the `python` / `pyo3` dependency so pure
  Rust ring, shared-memory, layout, and wait modules can be compiled and
  checked independently (required for Miri, Loom, and Python-free `clippy`).

## Unified Verification Runner (`scripts/verify.py`)

Run tiered checks locally via `scripts/verify.py` (uses `PYTHON` from the
environment or defaults to `sys.executable`):

```bash
# Fast local loop (~seconds): fmt, clippy, Rust tests, fast pytest/Hypothesis, stubtest
python scripts/verify.py --tier fast

# Full PR gate: adds --no-default-features clippy, Miri, Loom, Hypothesis ci profile,
# full pytest suite, examples, wheel+sdist build, and scripts/check_release.py
python scripts/verify.py --tier pr

# Deep soak gate: Hypothesis deep profile, --include-ignored Rust tests,
# plus cargo +stable mutants when cargo-mutants is installed on PATH
python scripts/verify.py --tier deep
```

Pass `--keep-dist` on `pr` or `deep` tiers to retain the temporary wheel and
sdist build directory after `scripts/check_release.py` finishes.

## Individual Verification Commands

Run individual layers directly when iterating on a specific subsystem:

```bash
# 1. Formatting & lints (default and pure-Rust --no-default-features)
cargo +stable fmt --check
cargo +stable clippy --locked --all-targets -- -D warnings
cargo +stable clippy --locked --no-default-features --all-targets -- -D warnings

# 2. Rust unit & ignored tests
cargo +stable test --locked
cargo +stable test --locked -- --include-ignored --nocapture

# 3. Miri (requires: rustup toolchain install nightly --component miri,rust-src)
cargo +nightly miri test --no-default-features

# 4. Loom concurrency model checks
RUSTFLAGS="--cfg loom" cargo +stable test --locked --no-default-features --release loom

# 5. Python tests & Hypothesis profiles (fast | ci | deep) and marker filters
HYPOTHESIS_PROFILE=fast python -m pytest -m "not slow and not stress"
HYPOTHESIS_PROFILE=ci python -m pytest -v
HYPOTHESIS_PROFILE=deep python -m pytest -v

# 6. Type stub parity & examples
python -m mypy.stubtest fast_multiprocessing._rust
python examples/spawn_queue.py
python examples/fixed_spsc_batch.py

# 7. Release metadata & mutation testing
python scripts/check_release.py
cargo +stable mutants --no-default-features
```

## Performance Changes

Always verify `build_profile() == "release"` before benchmarking:

```python
from fast_multiprocessing import build_profile

assert build_profile() == "release"
```

Use the warmup-and-barrier steady-state scripts in `benchmarks/` (`bench_queues.py`,
`bench_payload_sweep.py`, `bench_batch.py`, `bench_put_from.py`,
`bench_get_into.py`, `bench_fixed_spsc_sweep.py`, `bench_idle_cpu.py`) and record
the following. To refresh the README tables and all `release-<version>-*.json`
captures, run `python benchmarks/run_release_matrix.py 5` (which includes
`bench_idle_cpu.py`, `bench_payload_sweep.py`, and `--payload-kind oob`, using
`--min-duration` steady-state calibration), then report the median (± IQR) from
each file's `summary` block:

- exact commands, commit, OS/kernel, and CPU model (`x86_64` or Apple Silicon),
  plus `--pin-cpus` setting on Linux when pinning cores;
- Python version, topology, payload size, ring capacity, and batch size;
- steady-state throughput (`msgs/s`, `ns/msg`, `GiB/s`), active round-trip
  `p50/p99/p99.9` latency, parked kernel-wakeup `p50/p99` latency, and idle CPU
  impact across affected queue classes.

## Change Scope

Keep changes focused. Do not commit generated build artifacts, virtual
environments, or scratch files. Update `README.md`, `docs/usage.md`, and
`python/fast_multiprocessing/_rust.pyi` whenever public signatures or semantics
change.
