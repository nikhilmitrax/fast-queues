# Usage Guide

This guide covers the public queue classes, process sharing, buffer protocols,
packed batching, zero-copy slot claims, `ObjectQueue`, `TorchQueue`, tuning,
and lifecycle semantics for `fast-multiprocessing`.

## Queue Classes

Every native queue owns a fixed-capacity, power-of-two POSIX shared-memory ring
(`capacity` is a slot count, not a byte count; MPMC queues require
`capacity >= 2`, while SPSC queues support `capacity >= 1`).

| Class | Concurrency | Payload rule | Zero-copy claims |
| --- | --- | --- | --- |
| `Queue(capacity=4096, slot_size=4096, producer_claim_limit=None)` | MPMC | `0 ..= slot_size` bytes | `claim_get` |
| `FixedQueue(capacity=4096, record_size=64, producer_claim_limit=None, *, slot_size=None)` | MPMC | Exactly `record_size` bytes | `claim_get` |
| `SpscQueue(capacity=4096, slot_size=4096)` | SPSC | `0 ..= slot_size` bytes | `claim_get`, `claim_put` |
| `FixedSpscQueue(capacity=4096, record_size=64, *, slot_size=None)` | SPSC | Exactly `record_size` bytes | `claim_get`, `claim_put` |
| `ObjectQueue(capacity=512, slot_size=65536, *, spsc=False, producer_claim_limit=None, reductions=False)` | MPMC or SPSC | Pickled object `<= slot_size` | Used internally |
| `TorchQueue(maxsize=0, *, capacity=None, slot_size=65536, spsc=False, producer_claim_limit=None, tensor_mode="shared", inline_max_bytes=None)` | MPMC or SPSC | PyTorch tensors, dicts, and `ForkingPickler` reductions | Used internally |

Both `FixedQueue` and `FixedSpscQueue` accept `slot_size=` as a keyword alias
for `record_size` so factory code can instantiate any queue class uniformly.

All queues support the context-manager protocol (`with Queue(...) as q:`),
`capacity`, `slot_size`, `closed`, `qsize()`, `empty()`, `full()`, and
`close()`.

## Sharing Queues Across Processes

Queue handles pickle a lightweight shared-memory descriptor. Keep the parent's
queue handle open until spawned workers have started and attached.

```python
import multiprocessing as mp
from fast_multiprocessing import Queue


def produce(queue: Queue, count: int) -> None:
    for index in range(count):
        queue.put(index.to_bytes(8, "little"))


if __name__ == "__main__":
    ctx = mp.get_context("spawn")
    with Queue(capacity=1024, slot_size=8) as queue:
        child = ctx.Process(target=produce, args=(queue, 100))
        child.start()
        values = [int.from_bytes(queue.get(timeout=5.0), "little") for _ in range(100)]
        child.join(5.0)
        assert child.exitcode == 0 and values == list(range(100))
```

Note that `close()` sets a shared flag visible to all attached processes:
producers fail immediately with `RuntimeError("queue is closed")`, while
consumers drain any messages already in the ring before raising `RuntimeError`.
A producer can therefore signal end-of-stream with `put(...)` followed by
`close()`: every message published before `close()` is still delivered.

On the MPMC queues (`Queue`, `FixedQueue`, and `ObjectQueue(spsc=False)`), call
`close()` only after every producer's `put()` has returned. A `put()` that is
still in flight when another process closes the queue may publish its message
after a consumer has already received `RuntimeError` and stopped reading.

### Shared-memory lifetime and sizing

- Each queue is a POSIX shared-memory segment of roughly
  `capacity * slot_size` bytes (plus per-slot metadata on MPMC queues). The
  segment is unlinked when the creating process drops its handle.
- Segments are **not** cleaned up if the creating process exits without running
  destructors: `SIGKILL`, crashes, and `os._exit()`. `multiprocessing` worker
  processes exit through `os._exit()`, so create queues in the long-lived
  parent rather than inside workers. On Linux, leaked segments appear under
  `/dev/shm/fmp_*` and can be removed manually. On macOS they are not visible in
  the filesystem and persist until reboot.
- On Linux the segment is fully reserved with `posix_fallocate` at creation, so
  an undersized `/dev/shm` raises `RuntimeError` instead of crashing later with
  `SIGBUS`. Docker's default `/dev/shm` is 64 MiB; raise it with
  `--shm-size` (or a Kubernetes `emptyDir` with `medium: Memory`) for large rings.

`spawn`, `forkserver` (Linux default on Python 3.14+), and `fork` (Linux
default on Python 3.11-3.13) are all supported: `spawn` and `forkserver` attach
via lightweight shared-memory descriptors, while `fork` inherits the
`MAP_SHARED` ring directly with `owner_pid` unlink protection and shared-header
cursors.

## Single-Message Operations

```python
queue.put(data, block=True, timeout=None) -> None
queue.put_nowait(data) -> None

queue.get(block=True, timeout=None) -> bytes
queue.get_nowait() -> bytes

queue.get_into(buffer, block=True, timeout=None) -> int
```

- `put()` / `put_nowait()` accept `bytes` (via an exact `PyBytes` pointer fast
  path) **or** any C-contiguous buffer-protocol object (`bytearray`,
  `memoryview`, `array`, `numpy.ndarray`) without allocating an intermediate
  `bytes` copy.
- `get_into()` copies the next message into a writable C-contiguous buffer and
  returns the payload byte length. If `buffer` is smaller than the queued
  message, `ValueError` is raised **without** dropping the message from the
  queue.

## Blocking, Non-blocking, Timeouts & Signals

- `block=True, timeout=None`: spins briefly in user space (`pause` on x86-64,
  `isb sy` on ARM64) and then parks in the OS kernel (`SYS_futex` on Linux
  x86-64, `os_sync_wait_on_address` / `__ulock_wait` on macOS) at ~0% CPU.
- `block=True, timeout=seconds`: raises `queue.Full` or `queue.Empty` on
  expiration.
- `block=False` (or `put_nowait` / `get_nowait`): attempts immediately (ignoring
  `timeout`) and raises `queue.Full` or `queue.Empty`.
- Blocked `put()` / `get()` calls check Python signals periodically and respond
  promptly to `Ctrl-C` (`KeyboardInterrupt`).

## Sequence Batching (`put_many` / `get_many`)

```python
sent = queue.put_many(messages, block=True, timeout=None) -> int
items = queue.get_many(max_messages, block=True, timeout=None) -> list[bytes]
```

- `put_many()` accepts any `list`, `tuple`, or iterable of `bytes` or contiguous
  buffers (automatically accelerating repeated references such as `[payload] * n`).
- When `block=False`, `put_many()` enqueues as many messages as currently fit
  (`1..=len(messages)`) and returns that count, raising `queue.Full` (with
  `exc.sent == 0`) only if zero slots were free.
- When `block=True` raises `queue.Full`, `RuntimeError`, or `KeyboardInterrupt`
  after a partial `put_many()` / `put_batch()`, `exc.sent` records the number
  of items already enqueued.
- `get_many()` waits for at least one message (when `block=True`) and drains up
  to `max_messages` into a `list[bytes]`.

## Contiguous Packed Batching (`put_batch` / `get_batch_into`)

When messages live back-to-back in a flat buffer or 2D array, `put_batch` and
`get_batch_into` transfer entire batches in a single native call (and a single
mirrored `memcpy` across ring wraparound when `stride == slot_size` on
page-aligned rings):

```python
sent = queue.put_batch(
    buffer,
    max_messages=None,
    *,
    stride=None,
    block=True,
    timeout=None,
) -> int

copied = queue.get_batch_into(
    buffer,
    max_messages=None,
    *,
    stride=None,
    lengths=None,
    check=True,
    block=True,
    timeout=None,
) -> int
```

### Automatic `stride` and `max_messages` Inference

1. If `stride` is omitted:
   - For a 2D C-contiguous `memoryview` / array (`ndim == 2`), `stride` defaults
     to the row byte width.
   - For a 1D buffer, `stride` defaults to `slot_size` (`record_size` on fixed
     queues).
2. If `max_messages` is omitted:
   - Defaults to `total_buffer_bytes // stride` (requiring `buffer` to be an
     exact multiple of `stride`).

### Variable-Length Batch Receives (`lengths` & `check`)

- Pass `lengths=array("Q", [0]) * max_messages` (or any writable contiguous
  `uint64` buffer) to record the exact byte length of each received message at
  `buffer[i * stride : i * stride + lengths[i]]` with zero heap allocations.
- When `stride < slot_size` on `Queue` or `SpscQueue`, `check=True` (the
  default) verifies each message fits within `stride`. If a prefix fits before
  an oversized message, the valid prefix is returned first and the next call
  raises `ValueError` without losing the oversized message. Pass `check=False`
  only when all producers are guaranteed to write `<= stride` bytes. With
  `check=False`, an oversized message is truncated to `stride` bytes in
  `buffer`, while `lengths[i]` still reports its full original length, so
  `lengths[i] > stride` indicates truncation.

## Zero-Copy Slot Claims (`claim_get` / `claim_put`)

### Zero-Copy Consumer (`claim_get` on all 4 native queues)

```python
with queue.claim_get(timeout=1.0) as view:
    # `view` is a read-only `memoryview` of exact message length inside shared memory
    header_byte = view[0]
# Exiting the `with` block releases `view` and frees the ring slot.
```

Do not keep sliced sub-views (`sub = view[:8]`) alive past the `with` block. If
an unreleased sub-view remains exported, `__exit__` raises `BufferError` and the
ring slot is freed automatically once the last sub-view is released
(`sub.release()` or garbage collection).

On `SpscQueue` and `FixedSpscQueue`, a claim does not advance the shared cursor
until it is released. While a `claim_get()` view (or one of its leaked
sub-views) is active, every other consumer method on that handle (`get`,
`get_into`, `get_many`, `get_batch_into`, `claim_get`) raises
`RuntimeError("cannot call consumer method while a claim_get() view is active")`.
Likewise, producer methods raise while a `claim_put()` view is active. This
prevents duplicated or overwritten messages; release the claim first.

### Zero-Copy Producer (`claim_put` on `SpscQueue` and `FixedSpscQueue`)

```python
# Fixed publish length on SpscQueue (or default record_size on FixedSpscQueue):
with spsc_queue.claim_put(128) as dst:
    dst[:5] = b"hello"
    dst[5:] = b"\x00" * 123

# Dynamic publish length on SpscQueue:
claim = spsc_queue.claim_put()
with claim as dst:
    n = format_into(dst)
    claim.commit(n)
```

If `length=None` on variable-size `SpscQueue.claim_put()`, exiting the `with`
block normally without calling `commit(length)` or `abort()` raises
`ValueError` without publishing. If an exception escapes the `with` block or
`abort()` is called, the claim discards without advancing `enqueue_pos`.

## `ObjectQueue` (Python Objects + PEP 574 Out-of-Band Buffers)

`ObjectQueue` wraps `Queue` (`spsc=False`) or `SpscQueue` (`spsc=True`) using
stdlib `pickle` protocol 5:

- On send, objects are serialized with `pickle.dumps` into intermediate
  serialized bytes and copied into a shared-memory slot. Objects emitting PEP
  574 `PickleBuffer` views (such as `numpy.ndarray` or explicit
  `pickle.PickleBuffer`) frame their out-of-band buffers alongside the pickle
  metadata in the same shared-memory slot (using `claim_put()` when `spsc=True`,
  or an intermediate frame buffer when `spsc=False`).
- On receive, pure Python objects unpickle zero-copy from `claim_get()`, while
  out-of-band buffers are copied into owned `bytearray` objects before the
  claimed slot is released so returned objects safely outlive the slot claim.
- **Security / trust boundary:** like stdlib `multiprocessing.Queue`,
  `ObjectQueue` relies on `pickle`, which can execute arbitrary code when
  deserializing. Only share an `ObjectQueue` with trusted local processes.

```python
import pickle
from fast_multiprocessing import ObjectQueue

with ObjectQueue(capacity=512, slot_size=131072, spsc=True) as oq:
    oq.put({"meta": "frame-1", "payload": pickle.PickleBuffer(bytearray(65536))})
    item = oq.get()
```

### When to use `ObjectQueue` vs. `multiprocessing.Queue`

- `ObjectQueue` uses `pickle` protocol 5 with `PickleBuffer` out-of-band buffers
  (stdlib `multiprocessing.Queue` and `SimpleQueue` do not frame out-of-band
  `PickleBuffer` views), has no background feeder thread (`put()` writes
  synchronously into shared memory before returning), and achieves ~5.9x higher
  throughput and ~8.3–9.5x lower active round-trip latency on structured `dict`
  messages—and up to ~8.8x higher throughput (`48.8 GiB/s`) on `1 MiB`
  out-of-band `PickleBuffer` payloads (see the README benchmark tables).
- Pass `reductions=True` to `ObjectQueue` to serialize with
  `multiprocessing.reduction.ForkingPickler` instead of plain `pickle.dumps`,
  enabling `ForkingPickler.register` reducers and OS file-descriptor passing via
  `multiprocessing.reduction.DupFd` (the default `reductions=False` preserves the
  fastest pure-`pickle` path).
- Prefer stdlib `multiprocessing.Queue` when individual serialized payloads exceed
  a bounded `slot_size` (and are not reduced into shared-memory handles).

## `TorchQueue` and PyTorch `DataLoader`

`TorchQueue` and `get_torch_context()` provide a drop-in replacement for
`torch.multiprocessing.Queue` and `torch.utils.data.DataLoader` multiprocessing
contexts with **zero mandatory runtime dependencies** (`torch` is imported lazily
on construction and raises `ModuleNotFoundError` if PyTorch is not installed).

### `tensor_mode` options

- `"shared"` (default): Exact `torch.multiprocessing.Queue` semantics.
  `ForkingPickler` runs PyTorch's shared-memory and CUDA IPC reducers so CPU
  tensors are backed by PyTorch shared storage (`is_shared() == True`) and
  CUDA tensors pass IPC handles regardless of `slot_size` (only the compact
  reduction handle metadata lives in the ring slot).
- `"inline"`: Serializes unshared strided CPU tensor bytes directly inside the
  ring slot using PEP 574 `PickleBuffer` framing, avoiding per-tensor
  shared-memory file/segment creation and fd passing on fresh per-batch tensors.
  Received tensors are owned value copies (`is_shared() == False`), sibling
  views preserve storage aliasing, slices of larger storages are compacted to
  their element bytes when beneficial, and CUDA, sparse, quantized, nested, or
  non-leaf autograd tensors fall back to PyTorch's standard reducer (`non-leaf`
  tensors with `requires_grad=True` raise `RuntimeError`, matching
  `torch.multiprocessing.Queue`).
- `"auto"`: Hybrid transport. Keeps already-shared (`tensor.is_shared()`) CPU
  tensors and non-CPU/special tensors on PyTorch's reducers, inlines fresh
  unshared CPU tensors up to `inline_max_bytes` (default `slot_size - 1024`),
  and automatically spills larger or cumulative multi-tensor payloads to PyTorch
  shared memory instead of raising `ValueError`.

### Compatibility, `maxsize`, and closing semantics

- **`maxsize` and `capacity`:** `TorchQueue` accepts `maxsize` (`>= 0`, rounding
  positive values up to a power-of-two ring `capacity`: `>= 2` for MPMC, `>= 1`
  for `spsc=True`; `maxsize=0` defaults to `capacity=512`). Or pass `capacity=`
  explicitly (not both). In `TorchMultiprocessingContext.Queue(0)`, unset
  capacity defaults to `128`.
- **Feeder-thread no-ops:** `cancel_join_thread()` and `join_thread()` are
  provided for `multiprocessing.Queue` compatibility (`join_thread()` raises
  `ValueError` if the handle is not closed yet).
- **Local vs. global close:** Calling `queue.close()` closes only the local
  handle (matching `torch.multiprocessing.Queue.close()` semantics so shutting
  down a `DataLoader` worker or iterator does not disrupt sibling workers sharing
  the ring). Call `queue.close(global_close=True)`, `queue.close_global()`, or
  use a `with TorchQueue(...) as queue:` block in the owner process to close
  the underlying ring globally.
- **Linux sharing strategies:** Under PyTorch's `"file_descriptor"` sharing
  strategy on Linux, PyTorch's `DupFd` reduction requires `slot_size` large
  enough for serialized metadata and the `DupFd` state (the default
  `slot_size=65536` has ample headroom). Avoid sharing a `TorchQueue` across
  unrelated untrusted processes because `ForkingPickler` unpickling can execute
  arbitrary code.

```python
import torch
from torch.utils.data import DataLoader, TensorDataset
from fast_multiprocessing import TorchQueue, get_torch_context

if __name__ == "__main__":
    with TorchQueue(maxsize=64, slot_size=65536, tensor_mode="auto") as tq:
        tq.put({"x": torch.arange(6, dtype=torch.float32)})
        got = tq.get()
        assert torch.equal(got["x"], torch.arange(6, dtype=torch.float32))

    ctx = get_torch_context("spawn", capacity=64, slot_size=65536, tensor_mode="auto")
    dataset = TensorDataset(torch.arange(16, dtype=torch.float32).reshape(8, 2))
    loader = DataLoader(dataset, batch_size=4, num_workers=2, multiprocessing_context=ctx)
    total = sum(batch[0].shape[0] for batch in loader)
    assert total == 8
```

## Tuning Checklist

1. **Choose the most specific topology**: `FixedSpscQueue` > `SpscQueue` >
   `FixedQueue` > `Queue` > `ObjectQueue` > `TorchQueue`.
2. **Page-align ring payload regions** when using large batch wraparounds: when
   `capacity * slot_size` is a multiple of the OS page size (`4 KiB` on Linux
   x86-64, `16 KiB` on Apple Silicon), double-mapped virtual memory is activated
   automatically.
3. **Size streaming batches to `<= capacity // 2`** so producer and consumer
   pipeline concurrently without stalling on a full ring.
4. **Confirm release builds** before benchmarking:
   `assert fast_multiprocessing.build_profile() == "release"`.
