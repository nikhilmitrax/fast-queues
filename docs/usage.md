# Usage Guide

This guide covers the public queue families, process sharing, buffer layouts,
batch semantics, tuning, and lifecycle rules for `fast-multiprocessing`
0.1.

## Core Model

Every queue owns a fixed-capacity POSIX shared-memory ring. `capacity`
is the number of records in the ring, not a byte count.

Variable-record queues reserve `slot_size` bytes for each record and
accept messages from zero through `slot_size` bytes. Fixed-record
queues require every message to contain exactly `record_size` bytes.

| Class | Concurrency | Record size |
| --- | --- | --- |
| `Queue` | Multiple producers, multiple consumers | Variable |
| `FixedQueue` | Multiple producers, multiple consumers | Fixed |
| `SpscQueue` | One producer, one consumer | Variable |
| `FixedSpscQueue` | One producer, one consumer | Fixed |

Use an SPSC class only when the entire lifetime of the queue has exactly one
producer and one consumer. The implementation intentionally does not add
ownership checks to that hot path.

## Installation

Install a release wheel:

```bash
python -m pip install fast-multiprocessing
```

Or build from source with a Rust toolchain:

```bash
python -m pip install .
```

The validated release matrix is CPython 3.11-3.14 on macOS 11 or newer on Apple
Silicon.

## Sharing a Queue With Spawned Processes

Queue objects implement Python pickling by passing a shared-memory descriptor to
the child. Keep the creator process and its queue object alive until every child
has attached.

```python
import multiprocessing as mp

from fast_multiprocessing import Queue


def produce(queue: Queue, count: int) -> None:
    for index in range(count):
        queue.put(index.to_bytes(8, "little"))


if __name__ == "__main__":
    context = mp.get_context("spawn")
    queue = Queue(capacity=1024, slot_size=8)
    child = context.Process(target=produce, args=(queue, 100))
    child.start()

    try:
        values = [
            int.from_bytes(queue.get(timeout=5.0), "little")
            for _ in range(100)
        ]
        child.join(5.0)
        if child.exitcode != 0:
            raise RuntimeError(f"producer exited with {child.exitcode}")
        assert values == list(range(100))
    finally:
        if child.is_alive():
            child.terminate()
            child.join()
        queue.close()
```

A runnable version is in
[`examples/spawn_queue.py`](../examples/spawn_queue.py).

Do not call `close()` in a child while other processes still need the
queue. Closing one handle marks the shared queue closed for all handles.

## Constructors

```python
from fast_multiprocessing import FixedQueue, FixedSpscQueue, Queue, SpscQueue

general = Queue(
    capacity=4096,
    slot_size=4096,
    producer_claim_limit=None,
)
fixed = FixedQueue(
    capacity=4096,
    record_size=64,
    producer_claim_limit=None,
)
variable_spsc = SpscQueue(capacity=4096, slot_size=4096)
fixed_spsc = FixedSpscQueue(capacity=4096, record_size=64)
```

`producer_claim_limit` applies only to `Queue` and
`FixedQueue`. The default `None` selects an internal
automatic cap for blocking batch claims. Leave it at `None` unless a
representative MPSC benchmark demonstrates a better value.

Each class exposes `capacity` and `slot_size`. Fixed-record
classes also expose `record_size`. MPMC classes expose the configured
`producer_claim_limit`.

## Single-Message APIs

Use `put()` and `get()` for the simplest byte-oriented
interface:

```python
from fast_multiprocessing import Queue

queue = Queue(capacity=128, slot_size=1024)
try:
    queue.put(b"request")
    response = queue.get()
    assert response == b"request"
finally:
    queue.close()
```

`put()` accepts `bytes`. `put_from()` accepts
Python buffer-protocol objects and can avoid allocating an intermediate
`bytes` object:

```python
source = bytearray(b"mutable source")
queue.put_from(source)

target = bytearray(queue.slot_size)
length = queue.get_into(target)
assert target[:length] == source
```

`get()` returns a new `bytes` object.
`get_into()` writes into a writable, C-contiguous buffer and returns
the payload length.

## Blocking, Nonblocking, and Timeouts

Single-message and batch methods use the same keyword arguments:

```python
queue.put(b"data", block=True, timeout=1.0)
data = queue.get(block=True, timeout=1.0)
```

- `block=True, timeout=None` waits until the operation can proceed.
- `block=True, timeout=seconds` raises `queue.Full` or
  `queue.Empty` when the deadline expires.
- `block=False` performs a nonblocking attempt and raises
  `queue.Full` or `queue.Empty`.
- Passing a timeout with `block=False` raises `ValueError`.

Batch sends are not transactional. A nonblocking or timed batch send can enqueue
a prefix and then raise `queue.Full`. Use blocking batch sends when
the caller must know that all requested messages were accepted.

Batch receives request *up to* `max_messages`. They wait for the first
message when blocking, drain records currently available, and may return fewer
than the requested maximum.

## Object Batch APIs

`put_many()` and `get_many()` are convenient when Python
objects are already materialized:

```python
queue.put_many([b"a", b"bb", b"ccc"])
messages = queue.get_many(16)
assert messages == [b"a", b"bb", b"ccc"]
```

`put_many_repeated(data, count)` repeats one record without
constructing a Python list:

```python
sent = queue.put_many_repeated(b"x" * 64, 1024)
assert sent == 1024
```

For a blocking send without timeout, batch send methods return the requested
message count. `get_many()` returns a list containing up to
`max_messages` new `bytes` objects.

## Packed Producer Buffers

Use a packed producer when equal-size records are already contiguous:

```python
payload_size = 4
packed = b"aaaabbbbcccc"
sent = queue.put_many_from_bytes(packed, payload_size, 3)
assert sent == 3
```

For `Queue` and `SpscQueue`:

```text
put_many_from(buffer, payload_size, max_messages, ...)
put_many_from_bytes(data, payload_size, max_messages, ...)
```

The first `max_messages * payload_size` bytes are interpreted as
adjacent records. `put_many_from()` accepts a C-contiguous
buffer-protocol object. `put_many_from_bytes()` specializes immutable
`bytes`.

For `FixedQueue` and `FixedSpscQueue`,
`payload_size` passed to `put_many_from()` must equal
`record_size`. The immutable specialization already knows the size:

```text
put_many_from_bytes(data, max_messages, ...)
```

## Reusable Batch Receive Buffers

The receive API determines whether records are slot-strided or packed.

### Slot-Strided With Python Lengths

`get_many_into(buffer, max_messages)` writes each record at a full
queue-slot stride and returns a Python list of payload lengths:

```python
queue = Queue(capacity=8, slot_size=4)
queue.put_many([b"a", b"bb"])

output = bytearray(2 * queue.slot_size)
lengths = queue.get_many_into(output, 2)

assert lengths == [1, 2]
assert output[0:1] == b"a"
assert output[4:6] == b"bb"
```

For fixed queues, the stride is `record_size`.

### Slot-Strided With a Reusable Length Buffer

`get_many_into_lengths(buffer, lengths, max_messages)` avoids
allocating the Python length list. `lengths` must be a writable
C-contiguous buffer with at least `max_messages` native
`uint64` entries:

```python
from array import array

output = bytearray(2 * queue.slot_size)
lengths = array("Q", [0, 0])
count = queue.get_many_into_lengths(output, lengths, 2)

for index in range(count):
    start = index * queue.slot_size
    payload = output[start : start + lengths[index]]
    print(payload)
```

### Slot-Strided Count Only

`get_many_into_count(buffer, max_messages)` returns only the number of
records. Use it when every message fills its complete slot or when lengths are
known by the application.

### Packed Checked Receive

`get_many_into_packed_count(buffer, payload_size, max_messages)` writes
records contiguously with `payload_size` stride. It validates that each
dequeued record fits that stride:

```python
output = bytearray(payload_size * max_messages)
count = queue.get_many_into_packed_count(
    output,
    payload_size,
    max_messages,
)
```

### Packed Unchecked Fixed Receive

`get_many_fixed_into_count_unchecked()` and
`get_many_fixed_into_lengths_unchecked()` skip per-record size
validation. Only use them when every producer path guarantees the exact supplied
`payload_size`. Passing the wrong size violates the API contract and
can silently copy slot padding or stale bytes as payload data.

Fixed-record queues additionally require the supplied `payload_size`
to equal their configured `record_size`.

## Fast Fixed SPSC Pattern

The strongest local configuration uses 64-byte records, capacity 16384, and
8192-record batches:

```python
from fast_multiprocessing import FixedSpscQueue

record_size = 64
batch_size = 8192
queue = FixedSpscQueue(capacity=16384, record_size=record_size)
record = bytes(range(record_size))
packed = record * batch_size
output = bytearray(len(packed))

try:
    sent = queue.put_many_from_bytes(packed, batch_size)
    received = queue.get_many_into_count(output, batch_size)
    assert sent == received == batch_size
    assert output == packed
finally:
    queue.close()
```

A runnable version is in
[`examples/fixed_spsc_batch.py`](../examples/fixed_spsc_batch.py).

For a streaming producer and consumer, keep caller batches below the full ring
capacity. Half-capacity batches were the strongest setting on the benchmark
host.

## Tuning

1. Select the narrowest correct topology. `FixedSpscQueue` has the
   least metadata and synchronization overhead.
2. Use fixed records when the application protocol permits them.
3. Batch enough records to amortize Python calls, but benchmark batch size and
   capacity together.
4. Prefer `put_many_from_bytes()` for immutable packed data.
5. Reuse consumer buffers and request only the metadata the consumer needs.
6. Keep `producer_claim_limit=None` first; tune MPSC claim limits only
   with a representative workload.
7. Verify an optimized extension before measuring:

```python
from fast_multiprocessing import build_profile

assert build_profile() == "release"
```

The checked-in benchmark harness excludes process startup from throughput
timing. See [the result index](../benchmarks/results/README.md) before comparing
new runs with recorded artifacts.

## Lifecycle and Failure Semantics

- Keep the creator queue alive while spawned children attach to its shared
  memory name.
- `close()` is global to the shared ring, not local to one Python
  handle.
- Dropping the creator unlinks the shared-memory name. Existing mappings remain
  usable, but another process cannot attach by name afterward.
- `qsize()`, `empty()`, and `full()` are snapshots
  under concurrency.
- A process that exits while holding an unpublished or unreleased ring claim can
  leave the queue unable to make progress. Version 0.1 has no owner-death
  recovery.
- Always join workers before closing the queue.

## Troubleshooting

### `shm_open create failed`

The process cannot create POSIX shared memory. Check OS support, sandbox
permissions, container `/dev/shm` configuration, and per-user
shared-memory limits.

### An SPSC queue stops making progress

Confirm that exactly one process calls producer methods and exactly one process
calls consumer methods for the entire queue lifetime.

### `ValueError` for payload or buffer size

Variable messages cannot exceed `slot_size`; fixed messages must equal
`record_size`. Packed buffers must contain at least
`payload_size * max_messages` bytes, and reusable receive buffers must
use the layout required by the selected method.

### `queue.Full` or `queue.Empty`

These are the standard library exceptions. Increase capacity, use a blocking
operation, increase the timeout, or coordinate producer and consumer startup.

### `RuntimeError: queue is closed`

One attached process called `close()`. Treat queue closure as a
coordinated global lifecycle event.
