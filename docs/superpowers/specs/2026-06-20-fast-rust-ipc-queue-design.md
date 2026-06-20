# Fast Rust IPC Queue Design

## Goal

Build a Rust-backed Python multiprocessing primitive that can beat `torch.multiprocessing.Queue` on local-process message passing, then use the measured fast path as the foundation for a broader faster multiprocessing package.

The first milestone is not a full `multiprocessing` replacement. It is a benchmarked queue core with enough Python API surface to exercise real producer/consumer workloads and prove where the design is faster.

## Current Project State

The repository is empty at the start of this design. There is no existing package layout, git history, benchmark harness, or implementation to preserve.

Local environment observed on June 20, 2026:

- Python: `3.14.4`
- Rust: `rustc 1.93.0-nightly`
- Cargo: `cargo 1.93.0-nightly`
- OS: macOS Darwin 25.5.0 on ARM64

The first implementation target should optimize for this local environment, while keeping platform-specific pieces isolated so Linux support can be added later.

## Design Direction

Use a Rust extension module for Python and put the queue's coordination state in shared memory. The hot path should avoid Python feeder threads, avoid per-message kernel I/O, and avoid Python locks. Producers and consumers coordinate through atomics in a shared control block and move bytes through fixed-capacity shared-memory slots.

The Python API should initially expose a small `fast_multiprocessing.Queue` class:

```python
from fast_multiprocessing import Queue

queue = Queue(capacity=4096, slot_size=4096)
queue.put(b"payload")
payload = queue.get()
queue.close()
```

The queue accepts `bytes` directly on the fastest path. A compatibility layer can pickle arbitrary Python objects later, but the raw byte path is the performance baseline and must not be slowed down for compatibility.

## Architecture

### Python Package

The package should be named `fast_multiprocessing`.

Python-visible modules:

- `fast_multiprocessing.__init__`: exports the public `Queue`.
- `fast_multiprocessing.queue`: thin Python wrapper if needed for ergonomic defaults, validation, and future compatibility helpers.
- Rust extension module: owns shared memory handles, queue operations, and process-safe resource cleanup.

The Rust extension should be built with PyO3 through `maturin`, because that is the most direct route to a native Python package with Rust internals.

### Shared Memory Layout

The queue allocates one shared memory region containing:

- A fixed-size header with a magic value, version, capacity, slot size, flags, and lifecycle counters.
- Cache-line-padded atomic producer and consumer cursors.
- Per-slot sequence metadata for lock-free ring-buffer coordination.
- A contiguous payload area with `capacity * slot_size` bytes.

Each slot stores:

- Sequence number for ring-buffer ownership.
- Payload length.
- Payload bytes.

The first implementation should use fixed-size slots. Variable-size payload packing can come later if benchmarks show slot waste matters more than branch and metadata costs.

### Queue Semantics

The initial queue should support:

- `put(data: bytes, block: bool = True, timeout: float | None = None) -> None`
- `get(block: bool = True, timeout: float | None = None) -> bytes`
- `qsize() -> int`
- `empty() -> bool`
- `full() -> bool`
- `close() -> None`

Errors should be explicit:

- `ValueError` for payloads larger than `slot_size`.
- `queue.Full` for non-blocking or timed-out `put`.
- `queue.Empty` for non-blocking or timed-out `get`.
- `RuntimeError` for using a closed queue.

Timeout behavior should be correct before it is heavily optimized. The fast path is the uncontended `bytes` transfer with available slots/items.

### Process Sharing

The queue object must be transferable to Python child processes. The first implementation should support Python's spawn-style process startup on macOS by making the queue pickleable through a compact descriptor:

- Shared memory name or file descriptor identity.
- Capacity.
- Slot size.
- Ownership flag so only the creator unlinks the region.

Child processes reconstruct a handle from the descriptor and operate on the same shared-memory region.

### Synchronization Strategy

Use atomics for the queue fast path:

- Monotonic producer and consumer positions.
- Per-slot sequence numbers to detect slot availability.
- Acquire/release ordering around payload visibility.

The waiting strategy should be hybrid:

- Short spin for immediately available slots/items.
- Yield after the spin budget.
- Park/sleep for longer blocking waits.

The first implementation can use a simple spin-yield-sleep loop. More advanced futex/ulock/eventfd-style wakeups should be benchmark-driven follow-up work, because cross-platform waiting primitives can add complexity and kernel overhead.

### Queue Topology

The first implementation should target MPMC semantics because Python multiprocessing users often expect multiple producers and consumers. However, benchmark modes must separate:

- SPSC: one producer, one consumer.
- MPSC: many producers, one consumer.
- MPMC: many producers, many consumers.

If MPMC overhead prevents beating Torch for SPSC/MPSC, the project should add specialized queue constructors such as `SpscQueue` or mode flags. The final "fastest possible" direction should allow specialized topologies instead of forcing one general queue to win every case.

## Benchmark Plan

Benchmarks are first-class deliverables, not optional examples.

Compare against:

- `multiprocessing.Queue`
- `multiprocessing.SimpleQueue`
- `torch.multiprocessing.Queue` when Torch is installed
- The Rust-backed queue

Benchmark dimensions:

- Payload sizes: 8 B, 64 B, 1 KiB, 4 KiB, 64 KiB.
- Topologies: SPSC, MPSC, MPMC.
- Operations: sustained throughput and round-trip latency.
- Metrics: messages/sec, MiB/sec, p50 latency, p99 latency, CPU time where feasible.

The benchmark command should produce machine-readable JSON and a readable table. It should record Python, Rust, OS, CPU architecture, process start method, queue capacity, slot size, payload size, producer count, consumer count, and message count.

Success for the first implementation slice:

- The Rust-backed queue is functionally correct under process-based producer/consumer tests.
- The benchmark suite runs locally.
- At least one realistic `bytes` workload is materially faster than `torch.multiprocessing.Queue`, or, if Torch is not installed, faster than Python `multiprocessing.Queue` with the benchmark output clearly marking Torch as unavailable.

## Testing Plan

Use test-driven implementation.

Functional tests:

- Single-process `put`/`get` preserves bytes exactly.
- `put` rejects payloads larger than `slot_size`.
- Non-blocking `get` on an empty queue raises `queue.Empty`.
- Non-blocking `put` on a full queue raises `queue.Full`.
- A queue can be passed to a spawned child process and transfer bytes.
- Multiple producers deliver all messages exactly once.
- `close()` prevents further operations.

Stress tests:

- Repeated producer/consumer transfers with capacities smaller than message counts.
- MPSC and MPMC runs that validate no duplicates, missing messages, or corrupted payloads.

Benchmark tests:

- Benchmark command runs with a tiny message count in CI/local verification mode.
- JSON output contains all required metadata fields.

## Non-Goals For The First Milestone

The first milestone will not attempt:

- Full `multiprocessing.Queue` API compatibility.
- Transparent transfer of arbitrary Python objects on the fast path.
- Zero-copy Torch tensor transfer.
- Distributed or cross-machine message passing.
- Windows support.
- A complete `Process`, `Pool`, or `Manager` replacement.

These are later layers. The first milestone must protect the queue hot path from compatibility overhead until benchmarks show the core design is worth wrapping.

## Iteration Path Toward The Full Goal

1. Build and benchmark the raw bytes shared-memory queue.
2. Add specialized topologies if MPMC generality leaves performance on the table.
3. Add optional serialization helpers for Python objects.
4. Add Torch tensor-oriented paths after the byte queue has proven its coordination overhead.
5. Add process-management primitives only after the queue design is stable and measured.

## Open Engineering Risks

- macOS shared-memory APIs and Python spawn semantics may impose descriptor-management complexity.
- Pure spin/yield/sleep blocking may waste CPU or add tail latency under contention.
- Fixed-size slots may be inefficient for mixed payload sizes.
- MPMC correctness is harder than SPSC and must be proven with stress tests before speed claims matter.
- `torch.multiprocessing.Queue` may be unavailable in the local environment; benchmarks must handle this without hiding the comparison gap.

## Approval Gate

Implementation should start only after this design is reviewed. The first implementation plan should scaffold the package, write failing tests for the queue API, build the Rust extension, and add the benchmark harness in small test-driven steps.
