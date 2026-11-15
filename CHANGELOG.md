# Changelog

## 0.1.0

Alpha release of `fast-multiprocessing` for Linux `x86_64` and macOS Apple
Silicon (`arm64`).

### Interface & Features

- **Unified queue API** across `Queue`, `SpscQueue`, `FixedQueue`, and
  `FixedSpscQueue`:
  - `put` / `put_nowait` accepting `bytes` or any C-contiguous buffer-protocol
    object (`bytearray`, `memoryview`, `array`, `numpy.ndarray`).
  - `get` / `get_nowait` and `get_into` for single-message receives.
  - `put_many` / `get_many` for sequence and iterable batches.
  - `put_batch` / `get_batch_into` with automatic 1D/2D `stride` and
    `max_messages` inference and optional reusable `uint64` `lengths` output.
  - Zero-copy shared-memory `memoryview` claims via `claim_get` (all native
    queues) and `claim_put` (`SpscQueue`, `FixedSpscQueue`) with automatic
    context-exit invalidation and leaked-subview `BufferError` guards.
  - Context-manager (`with queue:`) support, `closed` property, and `slot_size`
    keyword compatibility on fixed-record queues.
- **`ObjectQueue`**: zero-dependency stdlib `pickle` protocol-5 wrapper with
  PEP 574 out-of-band `PickleBuffer` framing.

### Semantics & Safety

- `close()` lets consumers drain every message published before the close;
  consumers raise `RuntimeError` only once the ring is empty. The closed flag is
  read with `Acquire` ordering *before* checking for messages, so `put(); close()`
  can never be reported as closed while the final message is still queued.
- MPMC queues (`Queue`, `FixedQueue`, MPMC `ObjectQueue`) require `capacity >= 2`.
- SPSC claims are exclusive per handle: other consumer/producer methods raise
  `RuntimeError` while a `claim_get()` / `claim_put()` view is active.
- `SpscQueue.claim_put()` without `length` must `commit(length)` or `abort()`
  before exit, so stale bytes from earlier messages are never published.
- Partial `put_many()` / `put_batch()` failures (`queue.Full`, `RuntimeError`,
  `KeyboardInterrupt`) attach the enqueued count as `exc.sent`.
- `get_into()` checks the actual message length and keeps the message queued
  when the destination buffer is too small.
- Linux segments are reserved with `posix_fallocate`, so an undersized
  `/dev/shm` raises `RuntimeError` instead of `SIGBUS`.

### Performance & Systems Architecture

- **128-byte cache-line isolation** across shared ring headers, SPSC local
  cursors, and MPMC per-slot sequence metadata for x86-64 spatial prefetcher
  pairs and Apple Silicon coherence granules.
- **Compact `u32` SPSC length array** (16x smaller metadata footprint than 64B
  slot headers) with SIMD-vectorized batch length fills and full-slot checks.
- **Double-mapped virtual-memory ring buffers** (`PROT_NONE` reservation + twin
  `MAP_FIXED` shared aliases) enabling single-`memcpy` wraparound transfers on
  page-aligned rings, plus writable PTE pre-faulting (`MAP_POPULATE` + atomic
  page touch) and `fork`-safe `owner_pid` `shm_unlink` tracking.
- **Cross-process OS kernel parking**: shared `SYS_futex` on Linux `x86_64` and
  `os_sync_wait_on_address` / `__ulock_wait` on macOS with adaptive `pause` /
  `isb sy` spinning (~0% idle CPU and prompt `SIGINT` / `KeyboardInterrupt`
  handling).
- **Linux `x86_64` (`manylinux_2_28`) and macOS `arm64` wheels** for CPython
  3.11-3.14 validated in CI and `scripts/check_release.py`.
