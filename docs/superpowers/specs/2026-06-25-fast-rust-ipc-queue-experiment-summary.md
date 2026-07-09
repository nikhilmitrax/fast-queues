# Fast Rust IPC Queue Experiment Summary

## Scope

This experiment took the first Rust shared-memory queue milestone beyond a single
`Queue` implementation and tested specialized data paths for local Python IPC:

- MPMC variable-size `Queue`
- MPMC fixed-record `FixedQueue`
- SPSC variable-size `SpscQueue`
- SPSC fixed-record `FixedSpscQueue`

The best version for review keeps all four queue families. `FixedSpscQueue` is
the fastest measured path when the workload can use fixed-size SPSC records, but
the general and MPSC paths need separate producer-claim and variable-length
optimizations to cover broader multiprocessing use cases.

## Best Measured Path

The fastest local result is the fixed-record SPSC path:

- Queue/API: `FixedSpscQueue`
- Payload: 64-byte records
- Capacity: 16384 records
- Batch size: 8192 records
- Producer: `put_many_from_bytes()` or explicit repeated fixed-record batches
- Consumer: count-only reusable-buffer receive paths
- Recorded throughput: about 1.11 billion messages/s locally

The strongest confirmation artifacts are:

- `benchmarks/results/local-fixed-spsc-tuned-64b-2b.json`
- `benchmarks/results/local-fixed-spsc-bytes-send-64b-2b.json`
- `benchmarks/results/local-fixed-spsc-streaming-claim-64b-2b.json`

For a less specialized variable-size SPSC workload, the best retained paths are
the cached-cursor packed and repeated producer APIs. The recorded results are
about 388-398 million messages/s for packed or explicit repeated sends with
count-only reusable receives, and about 224 million messages/s when the consumer
also needs per-message lengths through a reusable `uint64` length buffer.

## Experiments Kept

### Reusable Buffers

`get_into()`, `put_from()`, and batched reusable-buffer APIs avoid Python
allocation and extra `bytes(buffer)` copies on the hot path. The 64 KiB focused
runs show reusable receive and producer buffers reaching roughly 18-19 GiB/s in
the SPSC case.

### Batch APIs

The branch adds or extends:

- `put_many()`
- `put_many_repeated()`
- `put_many_from()`
- `put_many_from_bytes()`
- `get_many()`
- `get_many_into()`
- `get_many_into_lengths()`
- `get_many_into_count()`
- `get_many_into_packed_count()`
- `get_many_fixed_into_count_unchecked()`
- `get_many_fixed_into_lengths_unchecked()`

The fastest paths avoid per-message Python objects on both sides of the queue.
The unchecked fixed-size receive methods are intentionally explicit APIs because
they assume the producer wrote fixed-size records.

### Producer Claim Limits

Large blocking producer claims can monopolize the ring in contended MPSC runs.
The best retained behavior keeps the public `producer_claim_limit=None` default
while applying internal caps for blocking batch claims:

- `Queue`: internal 64-record cap
- `FixedQueue`: internal 32-record cap

This improved the recorded MPSC packed `Queue` workload to about 142.5 million
messages/s versus about 21.6 million for an explicit effectively-unlimited claim
limit in the same artifact.

### Repeated Payloads

The branch detects exact repeated `list` and `tuple` batches, and also exposes
`put_many_repeated(data, count)` so callers can avoid constructing the Python
list entirely. The explicit repeated fixed SPSC API is one of the fastest paths:
about 1.13 billion messages/s at capacity 16384 with 8192-record batches.

### Length-Buffer Receives

`get_many_into_lengths(buffer, lengths, max_messages)` writes copied payload
lengths into a caller-provided writable `uint64` buffer and returns only the
message count. This keeps the consumer on a reusable-buffer path even when it
needs per-message lengths.

The focused `SpscQueue` length-buffer run records about 224.4 million messages/s
for this path versus about 185.9 million messages/s for the incumbent
list-returning `get_many_into()` path.

### SPSC Cursor Paths

The SPSC implementations now use cached producer/consumer cursor availability
for packed, repeated, full-slot, and reusable receive paths. This is what moves
the variable `SpscQueue` packed fixed-size path from the older roughly
216 million messages/s setting to about 516 million messages/s in the focused
comparison.

### Fixed-Record SPSC Ring

`FixedSpscQueue` removes per-slot length metadata and per-slot sequence atomics
from the fixed-record SPSC hot path. The retained implementation also splits
blocking fixed producer claims that would otherwise fill the whole ring, keeping
full-capacity caller batches from collapsing into producer/consumer phases.

## Best Version To Review

Review the current `fast-rust-ipc-queue` branch as the best version of these
experiments. It keeps:

- the high-throughput fixed SPSC path for workloads that can use fixed records;
- the faster variable SPSC paths for repeated, packed, and length-buffer cases;
- the MPSC producer-claim cap behavior for general and fixed queues;
- source-level fast-path guards and benchmark harness coverage for the hot-path
  assumptions that are easy to regress.

The project is still a queue-core milestone, not a full replacement for
`multiprocessing`. The benchmarked fast path is raw bytes or fixed-size records;
transparent object serialization and process-management APIs remain later work.

## Verification Notes

The recorded benchmark results under `benchmarks/results/` were produced from
local release builds using ready/start gated process timing, so process startup
is excluded from throughput windows.

The review branch was validated on macOS on 2026-07-09 with:

- `cargo fmt --check`
- 96 Rust tests, including POSIX shared-memory ring tests
- 389 Python tests against the release extension, including spawned-process and
  MPMC stress tests
- CPython 3.11-3.14 release-wheel builds, clean-environment installs, and queue
  smoke tests

The exact throughput numbers are machine-specific. Rerun the benchmark harness
on each target host before using them for capacity planning.
