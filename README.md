# fast-multiprocessing

Rust-backed multiprocessing primitives for local Python processes.

This is an alpha queue-core release for raw bytes and buffer-protocol data. It
is not yet a drop-in replacement for `multiprocessing`: it does not serialize
arbitrary Python objects or manage worker processes. The current wheel target is
macOS 11 or newer with CPython 3.11 or newer.

## Install

Build and install from a source checkout:

```bash
python3 -m pip install .
```

An installed package contains the native extension and has no runtime Python
dependencies.

## Quick Start

Use `Queue` for variable-length byte messages shared by any number of producers
and consumers:

```python
from fast_multiprocessing import Queue

queue = Queue(capacity=4096, slot_size=4096)
queue.put(b"hello")
assert queue.get() == b"hello"
queue.close()
```

Queues are pickleable and can be passed to `multiprocessing` processes created
with the `spawn` context:

```python
import multiprocessing as mp

from fast_multiprocessing import Queue


def produce(queue: Queue) -> None:
    queue.put(b"from child")


if __name__ == "__main__":
    context = mp.get_context("spawn")
    queue = Queue(capacity=1024, slot_size=256)
    child = context.Process(target=produce, args=(queue,))
    child.start()
    assert queue.get(timeout=5.0) == b"from child"
    child.join()
    queue.close()
```

For the highest throughput, use fixed-size records, one producer, one consumer,
and packed batches. The best local 64-byte configuration measured about 1.11
billion messages per second:

```python
from fast_multiprocessing import FixedSpscQueue

record_size = 64
batch_size = 8192
queue = FixedSpscQueue(capacity=16384, record_size=record_size)
batch = b"x" * (record_size * batch_size)
receive_buffer = bytearray(record_size * batch_size)

assert queue.put_many_from_bytes(batch, batch_size) == batch_size
assert queue.get_many_into_count(receive_buffer, batch_size) == batch_size
queue.close()
```

## Choose a Queue

| Queue | Topology | Record shape | Use when |
| --- | --- | --- | --- |
| `Queue` | MPMC | Variable, up to `slot_size` | You need the broadest producer/consumer support. |
| `FixedQueue` | MPMC | Exactly `record_size` | Multiple producers or consumers use fixed records. |
| `SpscQueue` | SPSC | Variable, up to `slot_size` | Exactly one producer and one consumer use variable records. |
| `FixedSpscQueue` | SPSC | Exactly `record_size` | You can use the fastest specialized path. |

SPSC queues require exactly one producer and one consumer; they do not enforce
that contract at runtime. All queue types accept bytes-like producer data and
support reusable writable receive buffers. `block=False` raises `queue.Full` or
`queue.Empty`; blocking calls accept `timeout=` in seconds.

Keep the process that created a queue, and its queue object, alive while child
processes attach to the shared-memory name. Calling `close()` marks the shared
queue closed for every process. `qsize()`, `empty()`, and `full()` are concurrent
snapshots and can change immediately after they return. As with other lock-free
shared-memory queues, an abrupt process exit while it owns an in-progress slot
claim can prevent subsequent progress; this alpha release does not provide
crash recovery.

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

The topology benchmark includes the general-purpose MPMC `Queue`, the fixed-record MPMC `FixedQueue`, the single-producer/single-consumer `SpscQueue`, and fixed-record `FixedSpscQueue`.

Run the reusable receive-buffer benchmark:

```bash
python3 benchmarks/bench_get_into.py --messages 4000 --payload-size 65536 --capacity 256 --slot-size 65536
```

Run the reusable producer-buffer benchmark:

```bash
python3 benchmarks/bench_put_from.py --messages 4000 --payload-size 65536 --capacity 256 --slot-size 65536 --batch-size 64
```

Run the batch API benchmark:

```bash
python3 benchmarks/bench_batch.py --messages 1000000 --payload-size 64 --capacity 4096 --batch-size 64 --topology spsc
```

The batch benchmark includes `Queue`, fixed-record MPMC `FixedQueue`, `SpscQueue`, and fixed-record `FixedSpscQueue`. Use `--topology mpsc` for four producers and one consumer, or `--topology mpmc` for four producers and four consumers; SPSC-only queues are skipped for `--topology mpsc` and `--topology mpmc` `--queue all` runs. When `--slot-size` is omitted, fixed-record modes use `--payload-size` as the slot size. Pass `--include-torch-baseline` to append a `torch.multiprocessing.Queue` single-message reference record to the JSON for direct fast-path comparisons.

For contended MPSC packed-producer runs, pass `--producer-claim-limit` to benchmark explicit claim-splitting settings for `Queue` or `FixedQueue`:

```bash
python3 benchmarks/bench_batch.py --messages 1000000 --payload-size 64 --capacity 8192 --batch-size 4096 --queue queue --topology mpsc --mode batch_from_fixed_into_count_unchecked --producer-claim-limit 32
```

Sweep fixed-record SPSC batch tuning:

```bash
python3 benchmarks/bench_fixed_spsc_sweep.py --messages 50000000 --payload-size 64 --capacities 4096,8192,16384 --batch-sizes 1024,2048,4096,8192 --modes batch_from_bytes_fixed_into_count_unchecked,batch_repeated_fixed_into_count_unchecked,batch_repeated_fixed_into_lengths_unchecked,batch_from_into_lengths,batch_from_bytes_fixed_into_lengths,batch_repeated_fixed_into_lengths
```

Use `--mode batch_from_into_lengths` to sweep `put_many_from()` with caller-provided length-buffer receives.
Use `--mode batch_from_bytes_fixed_into_lengths` to sweep the immutable-bytes fixed producer with caller-provided length-buffer receives.
Use `--mode batch_repeated_fixed_into_lengths_unchecked` to sweep repeated fixed-record sends with unchecked fixed-size receives and reusable length buffers.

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

The first Rust shared-memory queue milestone passes correctness tests and beats `torch.multiprocessing.Queue` in `benchmarks/results/local-baseline.json`. The benchmark harness starts timed throughput only after worker processes report ready, so process spawn overhead is excluded from the queue throughput window. The current recorded SPSC 64-byte baseline uses a release Rust build and Torch `2.12.1`, measuring `fast_multiprocessing.Queue` at about 7.39x the Torch queue throughput. In the same baseline, `FixedSpscQueue` records about 6.91x Torch throughput with ping-pong round-trip p50 around 0.25 us versus Torch around 32.31 us and round-trip p99 around 0.42 us versus Torch around 63.67 us.

Sequential topology runs in `benchmarks/results/local-spsc-64b.json`, `benchmarks/results/local-mpsc-64b.json`, and `benchmarks/results/local-mpmc-64b.json` show the fast queue ahead of Torch for 64-byte messages across SPSC, MPSC, and MPMC workloads. The current SPSC run records `fast_multiprocessing.Queue` at about 36.21x Torch throughput, `fast_multiprocessing.SpscQueue` at about 36.47x Torch throughput, and `fast_multiprocessing.FixedSpscQueue` at about 39.40x Torch throughput. `FixedSpscQueue` has the lowest recorded round-trip p50 in this run, about 0.25 us versus Torch around 32.33 us, and round-trip p99 around 1.08 us versus Torch around 54.67 us. The recorded MPSC and MPMC release-build gated-throughput ratios remain about 18.95x and 14.67x respectively.

The recorded SPSC payload sweep in `benchmarks/results/local-spsc-payload-sweep.json` shows the fast queue ahead of Torch from 8-byte messages through 64 KiB messages. The 64 KiB run records about 19.5 GiB/s for `fast_multiprocessing.Queue` versus about 3.1 GiB/s for Torch, with round-trip p50 around 4.21 us and p99 around 33.00 us.

For consumers that can reuse a receive buffer, `Queue.get_into(bytearray_or_memoryview)`, `SpscQueue.get_into(bytearray_or_memoryview)`, `FixedQueue.get_into(bytearray_or_memoryview)`, and `FixedSpscQueue.get_into(bytearray_or_memoryview)` avoid allocating a new Python `bytes` object for each message and return the payload length. The focused receive benchmark compares all four queue families with normal `get()`, `get_into(bytearray)`, and `get_into(memoryview(bytearray))`. In `benchmarks/results/local-get-into-64k.json`, the 64 KiB SPSC run records about 19.4 GiB/s with `get_into(bytearray)`, about 18.5 GiB/s with `get_into(memoryview(bytearray))`, and about 17.8 GiB/s with normal `get()`.

For producers that fill a reusable mutable buffer, `Queue.put_from(bytearray_or_memoryview)`, `SpscQueue.put_from(bytearray_or_memoryview)`, `FixedQueue.put_from(bytearray_or_memoryview)`, and `FixedSpscQueue.put_from(bytearray_or_memoryview)` accept Python buffer-protocol inputs and snapshot the payload into the queue. Contiguous buffers copy directly into shared memory, avoiding the `bytes(buffer)` allocation and extra copy. The focused producer benchmark compares general, SPSC, fixed-record, and fixed-record SPSC queues across single-message reusable-buffer sends, `put_many_from()` and `put_many_from_bytes()` packed batch modes, and `put_many_repeated()` for isolating producer-side batch overhead. In `benchmarks/results/local-put-from-64k.json`, the 64 KiB SPSC run records about 18.3 GiB/s with `put_from(bytearray)` versus about 15.1 GiB/s for `put(bytes(buffer))`; a prebuilt immutable `bytes` payload also records about 18.3 GiB/s.

For workloads that can batch small messages, `Queue` and `SpscQueue` support `put_many([...])`, `put_many_repeated(data, count)`, `put_many_from(buffer, payload_size, max_messages)`, `put_many_from_bytes(data, payload_size, max_messages)`, `get_many(max_messages)`, `get_many_into(buffer, max_messages)`, `get_many_into_lengths(buffer, lengths, max_messages)`, `get_many_into_count(buffer, max_messages)`, `get_many_into_packed_count(buffer, payload_size, max_messages)`, `get_many_fixed_into_count_unchecked(buffer, payload_size, max_messages)`, and `get_many_fixed_into_lengths_unchecked(buffer, lengths, payload_size, max_messages)` while preserving per-message FIFO order. `put_many_from_bytes()` is the immutable-bytes packed producer path; use batch modes `batch_from_bytes_into_count` and `batch_from_bytes_into_lengths` to measure it without Python buffer-protocol setup. The `get_many_into_lengths()` variant writes payload lengths into a caller-provided writable `uint64` buffer, such as `array.array("Q", ...)`, and returns only the count; use batch modes `batch_from_into_lengths` and `batch_repeated_into_lengths` to measure it with packed-buffer sends or explicit repeated sends. The unchecked fixed receive paths assume every dequeued record has exactly `payload_size` bytes, matching fixed-record producer paths; `batch_from_bytes_fixed_into_count_unchecked` measures immutable packed sends with count-only unchecked fixed-size receives across variable and fixed queues, while `batch_from_bytes_fixed_into_lengths_unchecked` measures the same immutable packed send path with unchecked fixed-size receives and reusable length buffers across variable and fixed queues. Use `batch_repeated_fixed_into_count_unchecked` and `batch_repeated_fixed_into_lengths_unchecked` to measure explicit repeated sends with those unchecked receive paths across variable and fixed queues. `Queue(capacity, slot_size, producer_claim_limit=None)` uses an internal 64-record cap for blocking batch producer claims, which avoids full-ring producer monopolies in contended MPSC workloads while leaving the public default as `None`; callers can pass an explicit `producer_claim_limit` to tune or approximate the old unlimited behavior. `FixedQueue(capacity, record_size, producer_claim_limit=None)` now uses an internal 32-record cap for blocking batch producer claims, while leaving the public default as `None`; callers can pass an explicit `producer_claim_limit` to tune or approximate the old unlimited behavior. `FixedQueue` keeps MPMC semantics for fixed-record workloads and skips per-slot length metadata on its fixed-size producer paths. `FixedQueue` and `FixedSpscQueue` also expose `get_many_into_lengths(buffer, lengths, max_messages)`, which writes the fixed record size into each copied `uint64` length slot, plus `put_many_from_bytes(data, max_messages)` for immutable fixed-record batches where the record size is already known, and `put_many_repeated(data, count)` for repeating one fixed record without constructing or scanning a Python list.

For fixed-record SPSC workloads, `FixedSpscQueue(capacity, record_size)` removes per-slot length metadata and per-slot sequence atomics from the hot path; it uses shared producer/consumer cursors plus contiguous fixed-record copies. In `benchmarks/results/local-batch-64b.json`, the 64-byte SPSC run records `Queue` at about 43.8 million messages/s with the Python `put_many()`/`get_many()` batch API, `SpscQueue` at about 49.9 million messages/s with the same API, `FixedSpscQueue` at about 46.9 million messages/s with the same API, and `FixedSpscQueue` at about 97.4 million messages/s with packed fixed-size producer batches plus packed reusable-buffer receives. The reusable-buffer `get_many_into()` batch mode records about 43.3 million messages/s for `Queue` and about 40.8 million messages/s for `SpscQueue`. A focused 10 million-message, 64-record MPMC packed-copy run in `benchmarks/results/local-queue-packed-copy-64b-10m.json` records `Queue` at about 190.0 million messages/s with packed producer batches plus count-only reusable-buffer receives, and about 153.8 million messages/s with packed producer batches plus unchecked fixed-size receives. A focused 10 million-message, 256-record fixed-queue comparison in `benchmarks/results/local-fixed-queue-batch-64b-10m.json` records `FixedQueue` at about 63.0 million messages/s with the Python `put_many()`/`get_many()` batch API after direct fixed-record claims, about 231.7 million messages/s with packed producer batches plus count-only reusable-buffer receives, and about 242.1 million messages/s with packed producer batches plus unchecked fixed-size receives. A focused 10 million-message, 256-record batch run in `benchmarks/results/local-fixed-slot-batch-64b-10m.json` measured the unchecked fixed receive path at about 235.5 million messages/s for `Queue`, about 251.6 million messages/s for `SpscQueue`, and about 378.8 million messages/s for `FixedSpscQueue`.

For fixed-record MPSC workloads, producer batch size is a major contention knob. In `benchmarks/results/local-fixed-queue-mpsc-batch-tuning-64b-100m.json`, `FixedQueue` with four producers, one consumer, 64-byte records, capacity 8192, packed producer batches, and count-only unchecked receives averaged about 90.9 million messages/s with 64-record producer batches, versus about 26.1 million messages/s with 4096-record producer batches. `FixedQueue` now uses a hidden `producer_claim_limit=32` default, which keeps 4096-record caller batches but splits each blocking producer claim internally; in `benchmarks/results/local-fixed-queue-mpsc-claim-limit-64b-100m.json`, the same MPSC workload averaged about 97.0 million messages/s with that explicit setting versus about 24.4 million messages/s with the former unlimited default.

The same producer-claim tuning applies to the general-purpose `Queue` packed producer path. In `benchmarks/results/local-queue-mpsc-claim-limit-64b-100m.json`, `Queue` with four producers, one consumer, 64-byte payloads, capacity 8192, 4096-record caller batches, and count-only unchecked receives averaged about 100.5 million messages/s with `producer_claim_limit=32`, versus about 25.8 million messages/s with the former unlimited default. After moving `Queue`'s default to the internal 64-record cap, `benchmarks/results/local-queue-auto-claim-limit-64b-100m.json` records the default at about 142.5 million messages/s mean for the same MPSC packed workload, versus about 21.6 million with an explicit effectively-unlimited limit in that run. The same artifact records SPSC packed throughput at about 272.0 million messages/s mean with the new default versus about 175.1 million with explicit unlimited.

For repeated variable-length payload batches such as `put_many([payload] * batch_size)`, `Queue` and `SpscQueue` detect exact repeated `list` and `tuple` batches and fill shared-memory slots from one source payload. In `benchmarks/results/local-general-repeated-list-detect-64b-200m.json`, repeated 64-byte payloads at capacity 8192 and 4096-record batches improved `Queue.put_many([payload] * batch_size)` from about 68.9 million to about 136.9 million messages/s mean locally, and improved `SpscQueue.put_many([payload] * batch_size)` from about 73.1 million to about 177.7 million messages/s mean locally. After moving the remaining variable/repeated `SpscQueue` batch paths to cached cursor availability, `benchmarks/results/local-spsc-variable-cursor-64b-200m.json` records `SpscQueue.put_many([payload] * batch_size)` plus count-only reusable receives at about 240.5 million messages/s mean, explicit `put_many_repeated(data, count)` plus count-only reusable receives at about 397.7 million messages/s mean, and packed `put_many_from()` plus count-only reusable receives at about 387.8 million messages/s mean. `SpscQueue` now also splits blocking batch producer claims that would otherwise fill the whole ring, matching the fixed SPSC streaming strategy for full-capacity caller batches. For callers that need per-message lengths back, `benchmarks/results/local-spsc-lengths-receive-64b-200m.json` records `SpscQueue.put_many([payload] * batch_size)` plus `get_many_into()` improving from about 43.3 million to about 188.7 million messages/s mean after batching payload and length copies in Rust, and `benchmarks/results/local-spsc-length-buffer-receive-64b-200m.json` records `SpscQueue.get_many_into_lengths()` with a reusable `uint64` length buffer at about 224.4 million messages/s mean versus about 185.9 million for the incumbent list-return `get_many_into()` path. `benchmarks/results/local-queue-lengths-receive-64b-200m.json` records the general-purpose `Queue` path improving from about 43.3 million to about 160.2 million messages/s mean with the same 64-byte repeated-payload workload. `put_many_repeated(data, count)` remains useful when callers want to avoid constructing the Python list entirely.

For repeated fixed-record Python batches such as `put_many([payload] * batch_size)`, `FixedQueue` and `FixedSpscQueue` detect the repeated `bytes` object and fill shared-memory records from a single source. In `benchmarks/results/local-fixed-repeated-batch-64b-50m.json`, `FixedSpscQueue` with reusable-buffer receives improved from about 94.1 million to about 104.6 million messages/s locally. The follow-up single-owner setup in `benchmarks/results/local-fixed-single-owner-repeated-batch-64b-50m.json` keeps one Python owner for all-repeated batches and only materializes the pointer array if the batch becomes mixed; compared with `964ef76`, `FixedSpscQueue` repeated batches with count-only reusable receives improved from about 105.0 million to about 117.1 million messages/s mean locally, while `FixedQueue` moved from about 65.1 million to about 67.2 million messages/s mean in the same mode. The explicit `put_many_repeated(data, count)` API removes the Python list work entirely for all-repeated fixed batches. In `benchmarks/results/local-fixed-repeated-api-spsc-64b-500m.json`, `FixedSpscQueue` repeated 64-byte records at capacity 16384 and 8192-record batches averaged about 1.132 billion messages/s, versus about 118.2 million for `put_many([payload] * batch_size)` with the same count-only reusable receive path; at full-capacity 16384-record batches it averaged about 1.085 billion versus about 114.9 million. In `benchmarks/results/local-fixed-repeated-api-queue-64b-200m.json`, `FixedQueue` at capacity 8192 and 4096-record batches improved from about 82.8 million to about 261.4 million messages/s mean locally.

Batch-size tuning matters for the cursor-only fixed queue. The sweep in `benchmarks/results/local-fixed-spsc-sweep-64b.json` found the best local 50 million-message run at capacity 8192 with 4096-record batches. A longer 200 million-message comparison in `benchmarks/results/local-fixed-spsc-tuned-64b-200m.json` measured about 1.076 billion messages/s for `FixedSpscQueue`, versus about 216.1 million messages/s for `SpscQueue` and about 167.6 million messages/s for `Queue` with the same 64-byte records, capacity, and batch size. After moving `SpscQueue`'s fixed-size packed producer/unchecked consumer path to cached SPSC cursor availability, `benchmarks/results/local-spsc-cursor-packed-64b-100m.json` records the same 8192-capacity, 4096-record batch setting at about 516.0 million messages/s mean locally. A later 2 billion-message confirmation in `benchmarks/results/local-fixed-spsc-tuned-64b-2b.json` found capacity 16384 with 8192-record batches averaging about 1.109 billion messages/s locally. With the same expanded setting, `benchmarks/results/local-fixed-spsc-bytes-send-64b-2b.json` records `put_many_from_bytes()` plus count-only reusable receives at about 1.117 billion messages/s mean locally, versus about 1.072 billion messages/s for the generic fixed-size `put_many_from()` mode in the same run. `FixedSpscQueue` now internally splits blocking fixed producer claims that would otherwise fill the whole ring, avoiding the former full-ring producer/consumer phase collapse; `benchmarks/results/local-fixed-spsc-streaming-claim-64b-2b.json` compares against `45db958` and records 16384-record batches improving from about 0.499 billion to about 1.050 billion messages/s mean locally, while the 8192-record batch setting remains in the same roughly 1.09-1.12 billion messages/s band.
