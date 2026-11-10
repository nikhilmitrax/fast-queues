# fast-multiprocessing

Rust-backed shared-memory queues for low-latency communication between local
Python processes.

`fast-multiprocessing` focuses on the queue hot path: raw bytes,
fixed-size records, packed batches, and reusable buffers. It provides MPMC and
SPSC queue families, works with Python's `multiprocessing`
`spawn` context, and has no runtime Python dependencies.

> [!IMPORTANT]
> Version 0.1 is an alpha queue-core release. It does not serialize arbitrary
> Python objects or manage worker processes, so it is not a drop-in replacement
> for the full `multiprocessing` package.

## Highlights

- Four queue families for variable or fixed records and MPMC or SPSC topology.
- POSIX shared memory with pickleable handles for spawned child processes.
- Blocking, nonblocking, and timeout-compatible `put()` and
  `get()` methods.
- Packed batch APIs that avoid one Python call and object allocation per record.
- Reusable producer and consumer buffers for allocation-sensitive workloads.
- Typed Python package with native CPython 3.11-3.14 wheels.

## Performance

The fastest recorded path is `FixedSpscQueue` with 64-byte records,
capacity 16384, and 8192-record packed batches:

| Local workload | Recorded throughput |
| --- | ---: |
| `FixedSpscQueue`, packed 64-byte records | about 1.11 billion messages/s |
| `SpscQueue`, packed or repeated 64-byte messages | about 388-398 million messages/s |
| `Queue`, four-producer packed 64-byte messages | about 142.5 million messages/s |
| Reusable 64 KiB SPSC buffers | about 18-19 GiB/s |

These are machine-specific release-build measurements. The benchmark harness
starts timing only after workers are ready, so process startup is excluded.
Raw-byte record rates are not directly comparable to queues that also perform
arbitrary-object serialization. Recorded SPSC, MPSC, and MPMC comparisons were
faster than `torch.multiprocessing.Queue` on the test host; see the
[experiment summary](docs/superpowers/specs/2026-06-25-fast-rust-ipc-queue-experiment-summary.md)
for methodology, exact configurations, and result artifacts.

## Requirements

| Component | Supported release target |
| --- | --- |
| Python | CPython 3.11-3.14 |
| Operating system | macOS 11 or newer on Apple Silicon |
| Process start method | `spawn` is tested |
| Payloads | `bytes` or contiguous buffer-protocol data |

The implementation uses POSIX shared memory. Linux is not yet part of the
release test matrix, and Windows is not supported.

## Installation

Install a published wheel:

```bash
python -m pip install fast-multiprocessing
```

To build from a source checkout, install a Rust toolchain and then run:

```bash
python -m pip install .
```

Release wheels contain the native extension and require no Rust toolchain at
runtime.

## Quick Start

`Queue` accepts variable-length byte messages from any number of
producers and consumers:

```python
from fast_multiprocessing import Queue

queue = Queue(capacity=4096, slot_size=4096)
try:
    queue.put(b"hello")
    assert queue.get() == b"hello"
finally:
    queue.close()
```

Queue objects are pickleable and can be passed directly to spawned processes.
See the runnable [spawn example](examples/spawn_queue.py) for process lifecycle
and error handling.

For the highest-throughput path, pack fixed-size records into one
`bytes` object and receive into a reusable buffer:

```python
from fast_multiprocessing import FixedSpscQueue

record_size = 64
batch_size = 8192
queue = FixedSpscQueue(capacity=16384, record_size=record_size)
packed = (b"x" * record_size) * batch_size
output = bytearray(record_size * batch_size)

try:
    assert queue.put_many_from_bytes(packed, batch_size) == batch_size
    assert queue.get_many_into_count(output, batch_size) == batch_size
    assert output == packed
finally:
    queue.close()
```

The same code is available as
[examples/fixed_spsc_batch.py](examples/fixed_spsc_batch.py).

## Choose a Queue

| Queue | Topology | Record shape | Recommended use |
| --- | --- | --- | --- |
| `Queue` | MPMC | Variable, up to `slot_size` | General-purpose byte messages. |
| `FixedQueue` | MPMC | Exactly `record_size` | Fixed records with multiple producers or consumers. |
| `SpscQueue` | SPSC | Variable, up to `slot_size` | Variable records with exactly one producer and one consumer. |
| `FixedSpscQueue` | SPSC | Exactly `record_size` | Fastest path when fixed records and SPSC ownership are possible. |

SPSC queues do not enforce their ownership contract at runtime. Using more than
one producer or more than one consumer with an SPSC queue is unsupported.

## Documentation

- [Usage guide](docs/usage.md): process sharing, buffer layouts, batching,
  blocking semantics, tuning, lifecycle, and troubleshooting.
- [Experiment summary](docs/superpowers/specs/2026-06-25-fast-rust-ipc-queue-experiment-summary.md):
  retained optimizations and the strongest performance evidence.
- [Benchmark result index](benchmarks/results/README.md): methodology and every
  checked-in local result artifact.
- [Changelog](CHANGELOG.md) and [release guide](docs/releasing.md): release scope,
  validation, and the GitHub draft release workflow.
- [Design document](docs/superpowers/specs/2026-06-20-fast-rust-ipc-queue-design.md):
  shared-memory layout and original queue design.

## Development

Create an environment and install an optimized editable build:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install maturin
python -m maturin develop --release
```

Run the correctness gates:

```bash
python -m unittest discover -s tests -p 'test*.py' -v
cargo test -- --nocapture
cargo fmt --check
```

Confirm that benchmarks are using optimized native code:

```python
from fast_multiprocessing import build_profile

assert build_profile() == "release"
```

Start with a small topology benchmark:

```bash
python benchmarks/bench_queues.py \
  --messages 100000 \
  --payload-size 64 \
  --capacity 4096 \
  --slot-size 64 \
  --topology spsc
```

Benchmark commands, tuning sweeps, and result fields are documented in the
[benchmark result index](benchmarks/results/README.md).

## Limitations

- Payloads are raw bytes; transparent pickle or Torch tensor serialization is
  outside the current scope.
- The package provides queues, not `Process`, `Pool`,
  executors, or worker supervision.
- SPSC ownership is the caller's responsibility.
- An abrupt process exit while it owns a ring claim can prevent further queue
  progress; version 0.1 has no crash recovery.
- `qsize()`, `empty()`, and `full()` are
  concurrent snapshots and can become stale immediately.
- Calling `close()` marks the shared queue closed for every attached
  process.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, correctness requirements, and
benchmark expectations.

## License

Distributed under the [MIT License](LICENSE).
