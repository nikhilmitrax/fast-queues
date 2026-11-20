# fast-multiprocessing

Shared-memory queues in Rust for sub-microsecond IPC between local Python processes on **Linux `x86_64`** and **macOS Apple Silicon**.

Python's `multiprocessing` makes it straightforward to bypass the GIL with worker processes, right up until those processes have to talk to each other. Under the hood, `multiprocessing.Queue` spawns a background feeder thread per producer, pickles every message without out-of-band buffer framing, acquires POSIX locks, and pushes bytes through OS pipes. On small or frequent messages, that overhead adds tens of microseconds of latency and caps throughput long before your CPU or memory bus runs out of steam.

`fast-multiprocessing` replaces that pipe-and-thread machinery with a lock-free POSIX shared-memory ring buffer. Active producers and consumers write and read directly in user space with zero syscalls, parking in the OS kernel (`futex` on Linux, `ulock` on macOS) only when a queue is empty or full. It ships typed wheels for CPython 3.11–3.14 with **zero runtime dependencies**, and supports raw `bytes`, contiguous buffers (`bytearray`, `memoryview`, `numpy.ndarray`), zero-copy shared-memory slot views, and arbitrary Python objects via `ObjectQueue`.

## What Changes in Practice

| Workload | `multiprocessing.Queue` | `fast-multiprocessing` | Speedup |
| --- | --- | --- | --- |
| `64 B` messages (`1P -> 1C`, Linux CI) | 60.4k msgs/s (`120.2 µs` RTT) | **6.39M msgs/s** (`0.59 µs` RTT) | **106x** throughput / **203x** lower RTT |
| `64 B` messages (`1P -> 1C`, Apple M4 Pro) | 215k msgs/s (`23.7 µs` RTT) | **28.08M msgs/s** (`0.21 µs` RTT) | **131x** throughput / **113x** lower RTT |
| Packed `64 B` batches (`put_batch` -> `get_batch_into`) | — | **228M msgs/s** (Linux CI) / **1.19B msgs/s** (M4 Pro) | `13.6 GiB/s` / `70.8 GiB/s` |
| Python `dict` objects (`ObjectQueue(spsc=True)`) | 53.1k (Linux) / 194k (M4 Pro) msgs/s | **157k** (Linux) / **1.14M** (M4 Pro) msgs/s | **3.0x–5.9x** throughput / **6.6x–8.3x** lower RTT |
| `1 MiB` PEP 574 `PickleBuffer` (`ObjectQueue(spsc=True)`) | `0.45` (Linux) / `5.51` (M4 Pro) GiB/s | **`8.25`** (Linux) / **`48.75`** (M4 Pro) GiB/s | **18.5x** (Linux) / **8.8x** (M4 Pro) |

See [Performance](#performance) for full tables across SPSC, MPSC, and MPMC topologies, payload sweeps, parked wakeup latency, and benchmark methodology.

## Installation

Install a prebuilt wheel:

```bash
python -m pip install fast-multiprocessing
```

Or build from source (requires a stable Rust toolchain):

```bash
python -m pip install .
```

**Compatibility:** CPython **3.11–3.14** on **Linux `x86_64`** (`manylinux_2_28` / glibc 2.28+) and **macOS 11+ (`arm64`)**. Typed (`py.typed` + `.pyi` stubs), zero runtime dependencies, and tested across `spawn`, `forkserver`, and `fork`.

## Quick Start

### 1. Send bytes and buffers across processes (`Queue`)

Queue handles are pickleable, so you can pass them straight to `multiprocessing` workers. `put()` takes `bytes` or any C-contiguous buffer (`bytearray`, `memoryview`, `array`, `numpy.ndarray`), and `get_into()` writes into a reusable buffer without allocating:

```python
import multiprocessing as mp
from fast_multiprocessing import Queue


def producer(queue: Queue) -> None:
    queue.put(b"hello")
    queue.put(bytearray(b"buffer-input"))


if __name__ == "__main__":
    ctx = mp.get_context("spawn")
    with Queue(capacity=1024, slot_size=256) as queue:
        proc = ctx.Process(target=producer, args=(queue,))
        proc.start()
        try:
            assert queue.get(timeout=5.0) == b"hello"

            scratch = bytearray(256)
            n = queue.get_into(scratch, timeout=5.0)
            assert scratch[:n] == b"buffer-input"

            proc.join(5.0)
            assert proc.exitcode == 0
        finally:
            if proc.is_alive():
                proc.terminate()
                proc.join()
```

See [`examples/spawn_queue.py`](examples/spawn_queue.py) for a multi-message `spawn` example.

### 2. Drop-in Python objects & out-of-band buffers (`ObjectQueue`)

If you are migrating off `multiprocessing.Queue` and need arbitrary Python objects, `ObjectQueue` wraps the native ring with `pickle` protocol 5 and frames PEP 574 `PickleBuffer` views (like NumPy arrays or explicit `pickle.PickleBuffer`s) in the shared-memory slot instead of flattening them through pipes:

```python
import pickle
from fast_multiprocessing import ObjectQueue

payload = bytearray(32768)

with ObjectQueue(capacity=512, slot_size=65536, spsc=True) as queue:
    queue.put({"task": 1, "values": [10, 20, 30]})
    assert queue.get() == {"task": 1, "values": [10, 20, 30]}

    queue.put({"frame": 7, "data": pickle.PickleBuffer(payload)})
    msg = queue.get()
    assert msg["frame"] == 7 and memoryview(msg["data"]).nbytes == 32768
```

### 3. Drop-in PyTorch tensors & `DataLoader` (`TorchQueue` / `get_torch_context`)

Need a drop-in replacement for `torch.multiprocessing.Queue` or faster IPC for `torch.utils.data.DataLoader` workers without adding runtime dependencies? `TorchQueue` uses `ForkingPickler` reductions with zero-copy ring slots, and `get_torch_context()` plugs straight into `DataLoader(..., multiprocessing_context=...)`:

```python
import torch
from torch.utils.data import DataLoader, TensorDataset
from fast_multiprocessing import TorchQueue, get_torch_context

if __name__ == "__main__":
    with TorchQueue(maxsize=128, slot_size=65536, tensor_mode="auto") as tq:
        tq.put({"batch": torch.arange(8, dtype=torch.float32)})
        assert tq.get()["batch"].tolist() == list(range(8))

    ctx = get_torch_context("spawn", capacity=128, slot_size=65536, tensor_mode="auto")
    loader = DataLoader(
        TensorDataset(torch.arange(16, dtype=torch.float32).reshape(8, 2)),
        batch_size=4,
        num_workers=2,
        multiprocessing_context=ctx,
    )
    assert sum(batch[0].shape[0] for batch in loader) == 8
```

### 4. True zero-copy slot views (`claim_put` / `claim_get`)

When you want to write or read payloads directly inside shared memory without copying at all, claim a `memoryview` onto the ring slot. `claim_get()` works on all four native queues; `claim_put()` is available on the single-producer, single-consumer queues (`SpscQueue` and `FixedSpscQueue`):

```python
from fast_multiprocessing import SpscQueue

with SpscQueue(capacity=1024, slot_size=65536) as queue:
    with queue.claim_put(5) as dst:
        dst[:] = b"world"

    with queue.claim_get() as src:
        assert bytes(src) == b"world"
```

### 5. Packed billion-message/s batches (`put_batch` / `get_batch_into`)

When records live back-to-back in a flat buffer or 2D array, `put_batch()` and `get_batch_into()` transfer an entire batch in one native call, inferring stride automatically from `record_size`, `slot_size`, or 2D `memoryview` row shapes:

```python
from fast_multiprocessing import FixedSpscQueue

record_size = 64
batch_size = 8192
packed = bytes(range(record_size)) * batch_size
output = bytearray(len(packed))

with FixedSpscQueue(capacity=16384, record_size=record_size) as queue:
    assert queue.put_batch(packed) == batch_size
    assert queue.get_batch_into(output) == batch_size
    assert output == packed
```

See [`examples/fixed_spsc_batch.py`](examples/fixed_spsc_batch.py).

## Choosing a Queue

Pick the most specific queue your workload allows:

| Queue | Topology | Record shape | Zero-copy claims | When to pick it |
| --- | --- | --- | --- | --- |
| `TorchQueue` | MPMC or SPSC (`spsc=True`) | PyTorch tensors, dicts, and custom `ForkingPickler` types | Used internally | You want a drop-in replacement for `torch.multiprocessing.Queue` or faster `DataLoader` worker IPC (`shared`, `inline`, or `auto` tensor modes). |
| `ObjectQueue` | MPMC or SPSC (`spsc=True`) | Pickled Python objects (`<= slot_size`) | Used internally | You want ordinary Python dicts/objects, NumPy/`PickleBuffer` payloads, or opt-in `reductions=True` (`ForkingPickler`) with minimal code changes. |
| `Queue` | MPMC | Variable (`0 ..= slot_size`) | `claim_get` | General-purpose bytes or buffers shared across multiple producers or consumers. |
| `FixedQueue` | MPMC | Fixed (`== record_size`) | `claim_get` | Fixed-width records (structs, headers, ticks) with multiple producers or consumers. |
| `SpscQueue` | SPSC | Variable (`0 ..= slot_size`) | `claim_get`, `claim_put` | Strictly 1 producer and 1 consumer sending variable-sized bytes/buffers, or when you want `claim_put`. |
| `FixedSpscQueue` | SPSC | Fixed (`== record_size`) | `claim_get`, `claim_put` | Highest raw throughput and lowest overhead when 1P/1C and fixed record size both fit. |

All four native byte-ring classes share the same core API: `put`, `put_nowait`, `get`, `get_nowait`, `get_into`, `put_many`, `get_many`, `put_batch`, `get_batch_into`, `claim_get`, `qsize`, `empty`, `full`, and `close` (plus `claim_put` on `SpscQueue` and `FixedSpscQueue`).

### When to use this — and when to stick with `multiprocessing.Queue`

- **Use `fast-multiprocessing`** when local IPC throughput, tail latency (`p99`), or serialization copying is bottlenecking your workers (including `PyTorch` tensors and `DataLoader` queues), and your serialized messages or reduction handles fit within a bounded `slot_size`.
- **Stick with stdlib `multiprocessing.Queue`** when individual serialized messages (not backed by PyTorch `shared` tensor handles) have unbounded or wildly unpredictable sizes (ring buffers preallocate `capacity * slot_size` bytes of shared memory up front), or on unsupported platforms (Windows, Linux ARM64). Use `ObjectQueue(..., reductions=True)` or `TorchQueue` when you need `ForkingPickler` OS file descriptor or tensor reductions.

## How It Stays Fast

1. **Direct user-space rings instead of pipes and feeder threads.** Active `put()` and `get()` calls read and write `MAP_SHARED` memory with lock-free atomics—no per-producer feeder thread, no POSIX semaphore acquisition, and zero `read`/`write` syscalls while traffic is flowing.
2. **Spin briefly, then park in the kernel.** Waiters spin briefly in user space (`pause` on x86-64, `isb sy` on ARM64) so back-to-back traffic stays in sub-microsecond latency, then sleep on `SYS_futex` (Linux) or `os_sync_wait_on_address` / `__ulock_wait` (macOS) at ~0.3–0.4% of a core while still waking promptly on `Ctrl-C` (`SIGINT`).
3. **Double-mapped virtual ring buffers.** When `capacity * slot_size` is page-aligned (`4 KiB` on Linux x86-64, `16 KiB` on Apple Silicon), the payload region is mapped twice back-to-back in virtual memory (`PROT_NONE` reservation + adjacent `MAP_FIXED` aliases). Batches that wrap around the end of the ring still copy in a single contiguous `memcpy`.
4. **128-byte cache-line isolation.** Read-mostly metadata, producer cursors, consumer cursors, and MPMC slot sequence numbers sit on separate 128-byte cache lines to avoid false sharing across x86-64 and Apple Silicon cores.
5. **Out-of-band `PickleBuffer` framing.** `ObjectQueue` runs `pickle.dumps` (protocol 5) with a `buffer_callback`, framing out-of-band `PickleBuffer` views alongside the pickle stream inside the shared-memory slot. Pure Python objects unpickle zero-copy directly from `claim_get()`, and out-of-band buffers are copied into owned `bytearray` objects before releasing the slot.
6. **PyTorch `ForkingPickler` & hybrid `shared` / `inline` / `auto` tensor transport.** `TorchQueue` lazily loads `torch` (`ModuleNotFoundError` if absent, keeping the package zero-dependency) and either delegates to PyTorch shared-memory / CUDA IPC handles (`tensor_mode="shared"`) or packs unshared CPU tensor bytes directly inside ring-buffer `PickleBuffer` frames (`tensor_mode="inline"` / `"auto"`), skipping per-tensor shared-memory segment allocation on small/medium fresh tensors.

## Performance

Release-build benchmarks use `spawn` workers, run an untimed warmup before a `multiprocessing.Barrier`, time steady-state worker loops with `perf_counter_ns` for `>= 1.0 s` (`>= 0.5 s` on multi-mode sweeps, excluding process startup and `join()`), and report **median (± IQR)**:

- **Linux x86-64 (AMD EPYC)**: GitHub Actions `ubuntu-24.04` VM (`AMD EPYC 7763`, `2` vCPUs — `1` physical core × `2` SMT threads, `Linux 7.0.0-1017-azure`, `/dev/shm` `tmpfs`, CPython `3.13.18`, **3 runs**; raw captures in [`benchmarks/results/linux-x86_64/release-0.1.0-*.json`](benchmarks/results/README.md); bare-metal Linux hosts can pass `--pin-cpus auto`).
- **Linux x86-64 (Intel Xeon)**: Debian 12 cloud VM (`Intel Xeon Platinum 8481C`, `2` vCPUs — `2` physical cores × `1` thread/core, `Linux 6.12.105+`, `/dev/shm` `tmpfs`, CPython `3.11.2`, **3 runs**; raw captures in [`benchmarks/results/linux-x86_64-xeon/release-0.1.0-*.json`](benchmarks/results/README.md)).
- **macOS Apple Silicon**: **Apple M4 Pro** (`14` logical CPUs, `macOS 27.2` / `Darwin 27.2.0`, CPython `3.13.13`, unpinned P-core scheduling, **5 runs**; raw captures in [`benchmarks/results/release-0.1.0-*.json`](benchmarks/results/README.md)).

Latency metrics across every table below come from two **two-process (`1P -> 1C`, single requester and echo worker) ping-pong** benchmarks:

- **Active RTT (`p50 / p99 / p99.9`)**: Back-to-back ping-pong over up to `100,000` samples on the hot user-space path (shown alongside multi-worker rows as the pair RTT on that queue class).
- **Parked Wake RTT (`p50 / p99`)**: Ping-pong paced with `300 µs` quiet gaps exceeding `FAST_SPIN_ITERS`, forcing real kernel `futex` / `ulock` sleep and wakeup transitions.

In `claim_get` / `claim_put` zero-copy rows, producer and consumer touch only an 8-byte sequence header in the slot without copying payload bytes; `GiB/s` rates marked `logical` reflect nominal `payload_size * messages_per_second`.

| Workload (`64 B` records unless noted) | Linux x86-64 (`2-vCPU EPYC 7763`) | Linux x86-64 (`2-core Xeon 8481C`) | macOS arm64 (`14-core M4 Pro`) |
| --- | ---: | ---: | ---: |
| `FixedSpscQueue.put_batch` -> `get_batch_into` | **228.07M ± 2.03M msgs/s** (`4.38 ns/msg`, `13.59 GiB/s`) | **101.97M ± 11.60M msgs/s** (`9.81 ns/msg`, `6.08 GiB/s`) | **1.19B ± 9.1M msgs/s** (`0.84 ns/msg`, `70.80 GiB/s`) |
| `SpscQueue.put_batch` -> `get_batch_into` | **221.64M ± 1.02M msgs/s** (`4.51 ns/msg`, `13.21 GiB/s`) | **96.24M ± 3.60M msgs/s** (`10.39 ns/msg`, `5.74 GiB/s`) | **1.03B ± 7.4M msgs/s** (`0.98 ns/msg`, `61.10 GiB/s`) |
| `Queue` (4-producer MPSC `put_batch`) | **21.46M ± 67.6k msgs/s** (`46.60 ns/msg`, `1.28 GiB/s`) | **24.49M ± 885k msgs/s** (`40.83 ns/msg`, `1.46 GiB/s`) | **28.21M ± 1.06M msgs/s** (`35.45 ns/msg`, `1.68 GiB/s`) |
| Single-message SPSC (`SpscQueue` / `FixedSpscQueue`) | **5.92–6.31M msgs/s** (`0.61–0.62 µs` active RTT p50) | **2.37–2.51M msgs/s** (`1.66–1.77 µs` active RTT p50) | **27.51–27.92M msgs/s** (`0.21 µs` active RTT p50) |
| Zero-copy `64 KiB` `claim_get` / `claim_put` (`FixedSpscQueue`) | **301k** / **221k msgs/s** (**18.40** / **13.49 GiB/s** logical) | **318k** / **257k msgs/s** (**19.40** / **15.72 GiB/s** logical) | **1.58M** / **970k msgs/s** (**96.56** / **59.19 GiB/s** logical) |
| Reusable `64 KiB` `put(buffer)` / `get_into(buffer)` | **249k–311k msgs/s** (`15.17–18.97 GiB/s`) | **113k–118k msgs/s** (`6.90–7.20 GiB/s`) | **680k–736k msgs/s** (`41.53–44.92 GiB/s`) |
| Blocked consumer idle CPU (`get(timeout=0.5)`) | **0.32–0.33% of one core** (vs. `0.03%` `mp.Queue`) | **0.24–0.27% of one core** (vs. `0.04%` `mp.Queue`) | **0.38–0.40% of one core** (vs. `0.03%` `mp.Queue`) |

<details>
<summary><strong>Full macOS Apple Silicon benchmarks (14-core Apple M4 Pro, 5 runs)</strong></summary>

#### Raw Bytes & Buffers (`--payload-kind bytes`)

| Workload | Queue | Throughput (median ± IQR) | Per-msg | Active RTT (p50 / p99 / p99.9) | Parked Wake RTT (p50 / p99) | Speedup vs. `mp.Queue` |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 215k ± 3.9k msgs/s | 4,650 ns | 23.67 / 40.79 / 51.29 µs | 48.08 / 111.80 µs | 1.0x |
| `64 B` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 372k ± 9.3k msgs/s | 2,691 ns | 15.83 / 28.42 / 38.75 µs | 35.04 / 115.30 µs | 1.7x |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.Queue` | **28.08M ± 3.06M msgs/s** | **35.6 ns** | **0.21 / 0.33 / 0.54 µs** | **8.46 / 15.09 µs** | **131x** (113x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.SpscQueue` | **27.92M ± 491k msgs/s** | **35.8 ns** | **0.21 / 0.67 / 0.79 µs** | **8.54 / 16.10 µs** | **130x** (113x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedSpscQueue` | **27.51M ± 528k msgs/s** | **36.4 ns** | **0.21 / 0.29 / 0.42 µs** | **8.17 / 12.54 µs** | **128x** (114x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `FixedSpscQueue` (`put_batch` -> `get_batch_into`) | **1.19B ± 9.1M msgs/s** | **0.84 ns** | — | — | **~5,524x** |
| `64 B` MPSC (`4P -> 1C`) | `multiprocessing.Queue` | 125k ± 3.6k msgs/s | 7,976 ns | 27.12 / 43.29 / 54.08 µs | 49.40 / 122.75 µs | 1.0x |
| `64 B` MPSC (`4P -> 1C`) | `fast_multiprocessing.Queue` | **6.59M ± 27k msgs/s** | **151.7 ns** | **0.21 / 0.33 / 0.42 µs** | **8.04 / 13.25 µs** | **52.6x** (130x lower active RTT) |
| `64 B` MPSC (`4P -> 1C`) | `fast_multiprocessing.FixedQueue` | **7.06M ± 235k msgs/s** | **141.7 ns** | **0.25 / 0.33 / 0.42 µs** | **7.83 / 12.29 µs** | **56.3x** (109x lower active RTT) |
| `64 B` MPMC (`4P -> 4C`) | `multiprocessing.Queue` | 117k ± 628 msgs/s | 8,571 ns | 27.04 / 43.00 / 54.00 µs | 52.04 / 108.13 µs | 1.0x |
| `64 B` MPMC (`4P -> 4C`) | `fast_multiprocessing.FixedQueue` | **5.70M ± 38k msgs/s** | **175.5 ns** | **0.25 / 0.38 / 0.75 µs** | **8.35 / 14.08 µs** | **48.8x** (108x lower active RTT) |
| `64 KiB` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 54.6k ± 595 msgs/s (`3.33 GiB/s`) | 18,308 ns | 49.79 / 72.04 / 85.63 µs | 78.40 / 169.69 µs | 1.0x |
| `64 KiB` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 63.5k ± 556 msgs/s (`3.88 GiB/s`) | 15,739 ns | 38.12 / 61.79 / 96.42 µs | 64.83 / 139.65 µs | 1.2x |
| `64 KiB` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedSpscQueue` | **697k ± 7.0k msgs/s (`42.56 GiB/s`)** | **1,434 ns** | **3.92 / 7.96 / 17.04 µs** | **13.92 / 24.90 µs** | **12.8x** (12.7x lower active RTT) |

#### SPSC Payload-Size Sweep (`64 B` -> `1 MiB`, `bench_payload_sweep.py`)

Shows the crossover from per-message overhead (`<= 1 KiB`) to memory-bandwidth copying (`>= 64 KiB`), and why zero-copy `claim_put`/`claim_get` stays flat at ~2.2M msgs/s all the way to `1 MiB` (rates labeled `logical` reflect nominal `payload_size * messages_per_second`):

| Payload | `mp.Queue` | `mp.SimpleQueue` | `FixedSpscQueue` (`put`/`get`) | `FixedSpscQueue` (`put`/`get_into`) | `FixedSpscQueue` (`claim_put`/`claim_get` zero-copy) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` | 216k msgs/s (`0.01 GiB/s`) | 362k msgs/s (`0.02 GiB/s`) | **27.37M msgs/s (`1.63 GiB/s`)** | 5.21M msgs/s (`0.31 GiB/s`) | 2.20M msgs/s (`0.13 GiB/s` logical) |
| `1 KiB` | 195k msgs/s (`0.19 GiB/s`) | 329k msgs/s (`0.31 GiB/s`) | **16.65M msgs/s (`15.87 GiB/s`)** | 4.63M msgs/s (`4.41 GiB/s`) | 2.26M msgs/s (`2.16 GiB/s` logical) |
| `64 KiB` | 54.6k msgs/s (`3.33 GiB/s`) | 66.4k msgs/s (`4.05 GiB/s`) | **701k msgs/s (`42.79 GiB/s`)** | 678k msgs/s (`41.38 GiB/s`) | **2.21M msgs/s (`134.66 GiB/s` logical)** |
| `1 MiB` | 5.73k msgs/s (`5.60 GiB/s`) | 5.89k msgs/s (`5.75 GiB/s`) | 56.5k msgs/s (`55.16 GiB/s`) | **56.9k msgs/s (`55.58 GiB/s`)** | **2.23M msgs/s (`2,179 GiB/s` logical)** |

#### Python Objects & PEP 574 `PickleBuffer` (`ObjectQueue` vs. `multiprocessing`)

| Workload | Queue | Throughput (median ± IQR) | Active RTT (p50 / p99) | Parked Wake RTT (p50 / p99) | Speedup vs. `mp.Queue` |
| --- | --- | ---: | ---: | ---: | ---: |
| `dict` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 194k ± 1.9k msgs/s | 25.46 / 42.17 µs | 53.77 / 104.85 µs | 1.0x |
| `dict` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 337k ± 4.1k msgs/s | 17.71 / 28.25 µs | 37.92 / 102.87 µs | 1.7x |
| `dict` SPSC (`1P -> 1C`) | `fast_multiprocessing.ObjectQueue(spsc=True)` | **1.14M ± 19k msgs/s** | **3.08 / 4.42 µs** | **16.02 / 25.88 µs** | **5.9x** (8.3x lower active RTT) |
| `dict` MPSC (`4P -> 1C`) | `multiprocessing.Queue` | 128k ± 738 msgs/s | 29.54 / 46.13 µs | 51.69 / 110.29 µs | 1.0x |
| `dict` MPSC (`4P -> 1C`) | `multiprocessing.SimpleQueue` | 113k ± 1.3k msgs/s | 17.75 / 29.00 µs | 41.56 / 102.47 µs | 0.9x |
| `dict` MPSC (`4P -> 1C`) | `fast_multiprocessing.ObjectQueue` | **749k ± 49k msgs/s** | **3.12 / 4.42 µs** | **14.92 / 24.85 µs** | **5.9x** (9.5x lower active RTT) |
| `1 MiB` `PickleBuffer` SPSC | `multiprocessing.Queue` | 5.64k ± 71 msgs/s (`5.51 GiB/s`) | 422.17 / 491.02 µs | 528.65 / 702.35 µs | 1.0x |
| `1 MiB` `PickleBuffer` SPSC | `multiprocessing.SimpleQueue` | 5.84k ± 50 msgs/s (`5.70 GiB/s`) | 397.38 / 474.97 µs | 495.46 / 647.67 µs | 1.0x |
| `1 MiB` `PickleBuffer` SPSC | `fast_multiprocessing.ObjectQueue` | **17.85k ± 76 msgs/s (`17.43 GiB/s`)** | **117.42 / 155.42 µs** | **163.23 / 228.17 µs** | **3.2x** (3.6x lower active RTT) |
| `1 MiB` `PickleBuffer` SPSC | `fast_multiprocessing.ObjectQueue(spsc=True)` | **49.92k ± 67 msgs/s (`48.75 GiB/s`)** | **62.27 / 86.33 µs** | **97.98 / 166.82 µs** | **8.8x** (6.8x lower active RTT) |

#### PyTorch Tensors & `DataLoader` Batches (`TorchQueue` vs. `torch.multiprocessing.Queue`)

Single-run measurements on Apple M4 Pro with `torch 2.15.0` (`file_system` sharing strategy, `spawn` workers, `>= 1.0 s` timed loop; active and parked wake RTT measured via two-process `1P -> 1C` ping-pong). In `shared` rows, tensors stay in PyTorch shared memory without copying payload bytes through the ring, so `GiB/s` rates marked `logical` reflect nominal `payload_size * messages_per_second`:

| Workload | Queue | Throughput | Active RTT (p50 / p99) | Parked Wake RTT (p50 / p99) | Speedup vs. `torch.mp.Queue` |
| --- | --- | ---: | ---: | ---: | ---: |
| `shared` `1 MiB` handle SPSC (`1P -> 1C`) | `torch.multiprocessing.Queue` | 33.3k msgs/s (`32.51 GiB/s` logical) | 90.08 / 131.54 µs | 123.17 / 284.83 µs | 1.0x |
| `shared` `1 MiB` handle SPSC (`1P -> 1C`) | `fast_multiprocessing.TorchQueue(shared, spsc=True)` | **37.0k msgs/s (`36.15 GiB/s` logical)** | **53.46 / 90.08 µs** | **73.35 / 114.36 µs** | **1.1x** (1.7x lower active RTT) |
| `fresh` `64 B` CPU tensor SPSC (`1P -> 1C`) | `torch.multiprocessing.Queue` | 22.8k msgs/s | 107.98 / 199.58 µs | 159.06 / 254.02 µs | 1.0x |
| `fresh` `64 B` CPU tensor SPSC (`1P -> 1C`) | `fast_multiprocessing.TorchQueue(auto, spsc=True)` | **115k msgs/s** | **25.38 / 33.96 µs** | **45.33 / 71.72 µs** | **5.0x** (4.3x lower active RTT) |
| `fresh` `64 B` CPU tensor SPSC (`1P -> 1C`) | `fast_multiprocessing.TorchQueue(inline, spsc=True)` | **124k msgs/s** | **23.58 / 29.96 µs** | **46.58 / 247.38 µs** | **5.4x** (4.6x lower active RTT) |
| `fresh` `64 KiB` CPU tensor SPSC (`1P -> 1C`) | `torch.multiprocessing.Queue` | 8.33k msgs/s (`0.51 GiB/s`) | 167.52 / 300.46 µs | 180.38 / 321.01 µs | 1.0x |
| `fresh` `64 KiB` CPU tensor SPSC (`1P -> 1C`) | `fast_multiprocessing.TorchQueue(inline, spsc=True)` | **18.8k msgs/s (`1.15 GiB/s`)** | **39.62 / 100.89 µs** | **66.79 / 206.21 µs** | **2.3x** (4.2x lower active RTT) |
| `fresh` `1 MiB` CPU tensor SPSC (`1P -> 1C`) | `torch.multiprocessing.Queue` | 6.65k msgs/s (`6.50 GiB/s`) | 211.94 / 329.70 µs | 245.08 / 394.58 µs | 1.0x |
| `fresh` `1 MiB` CPU tensor SPSC (`1P -> 1C`) | `fast_multiprocessing.TorchQueue(inline, spsc=True)` | **14.2k msgs/s (`13.82 GiB/s`)** | **93.42 / 206.63 µs** | **128.77 / 398.70 µs** | **2.1x** (2.3x lower active RTT) |
| `batch_dict` `64 B` tensor MPSC (`4P -> 1C`) | `torch.multiprocessing.Queue` | 22.5k msgs/s | 108.42 / 152.79 µs | 149.00 / 241.55 µs | 1.0x |
| `batch_dict` `64 B` tensor MPSC (`4P -> 1C`) | `fast_multiprocessing.TorchQueue(auto)` | **184k msgs/s** | **26.96 / 37.50 µs** | **47.58 / 98.57 µs** | **8.2x** (4.0x lower active RTT) |
| `batch_dict` `64 KiB` tensor MPSC (`4P -> 1C`) | `torch.multiprocessing.Queue` | 13.7k msgs/s (`0.84 GiB/s`) | 170.23 / 288.67 µs | 178.25 / 320.01 µs | 1.0x |
| `batch_dict` `64 KiB` tensor MPSC (`4P -> 1C`) | `fast_multiprocessing.TorchQueue(inline)` | **30.6k msgs/s (`1.87 GiB/s`)** | **44.08 / 116.46 µs** | **72.38 / 208.68 µs** | **2.2x** (3.9x lower active RTT) |

</details>

<details>
<summary><strong>Full Linux x86-64 benchmarks (ubuntu-24.04 VM, 2-vCPU AMD EPYC 7763, 3 runs)</strong></summary>

On this `2`-vCPU (`1` core × `2` SMT threads) runner, `4P -> 1C` MPSC (`5` workers) and `4P -> 4C` MPMC (`8` workers) oversubscribe the VM's hardware threads, capping aggregate multi-worker throughput relative to dedicated cores while active ping-pong RTT remains `0.58–0.60 µs`.

#### Raw Bytes & Buffers (`--payload-kind bytes`)

| Workload | Queue | Throughput (median ± IQR) | Per-msg | Active RTT (p50 / p99 / p99.9) | Parked Wake RTT (p50 / p99) | Speedup vs. `mp.Queue` |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 60.4k ± 238 msgs/s | 16,567 ns | 120.22 / 159.04 / 190.24 µs | 134.54 / 181.98 µs | 1.0x |
| `64 B` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 55.8k ± 233 msgs/s | 17,932 ns | 71.73 / 107.71 / 117.59 µs | 81.95 / 107.36 µs | 0.9x |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.Queue` | **6.39M ± 126k msgs/s** | **156.6 ns** | **0.59 / 0.70 / 1.07 µs** | **12.68 / 25.87 µs** | **106x** (203x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedQueue` | **6.41M ± 110k msgs/s** | **155.9 ns** | **0.59 / 0.69 / 1.19 µs** | **12.85 / 24.72 µs** | **106x** (203x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.SpscQueue` | **5.92M ± 144k msgs/s** | **169.0 ns** | **0.61 / 0.69 / 5.27 µs** | **12.86 / 26.49 µs** | **98.1x** (197x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedSpscQueue` | **6.31M ± 99.3k msgs/s** | **158.4 ns** | **0.62 / 0.69 / 2.01 µs** | **12.93 / 27.24 µs** | **105x** (194x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `FixedSpscQueue` (`put_batch` -> `get_batch_into`) | **228.07M ± 2.03M msgs/s** | **4.38 ns** | — | — | **~3,778x** |
| `64 B` MPSC (`4P -> 1C`) | `multiprocessing.Queue` | 65.3k ± 821 msgs/s | 15,320 ns | 119.54 / 157.90 / 188.27 µs | 132.46 / 176.88 µs | 1.0x |
| `64 B` MPSC (`4P -> 1C`) | `fast_multiprocessing.Queue` | **410k ± 55.7k msgs/s** | **2,441 ns** | **0.60 / 0.72 / 1.23 µs** | **12.60 / 23.77 µs** | **6.3x** (199x lower active RTT) |
| `64 B` MPSC (`4P -> 1C`) | `fast_multiprocessing.FixedQueue` | **584k ± 91.7k msgs/s** | **1,713 ns** | **0.60 / 0.72 / 1.07 µs** | **12.70 / 26.26 µs** | **8.9x** (199x lower active RTT) |
| `64 B` MPMC (`4P -> 4C`) | `multiprocessing.Queue` | 66.2k ± 1.5k msgs/s | 15,112 ns | 120.66 / 162.10 / 251.16 µs | 131.47 / 169.09 µs | 1.0x |
| `64 B` MPMC (`4P -> 4C`) | `fast_multiprocessing.FixedQueue` | **1.54M ± 451k msgs/s** | **650.9 ns** | **0.58 / 0.69 / 1.11 µs** | **12.84 / 24.29 µs** | **23.2x** (208x lower active RTT) |
| `64 KiB` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 11.3k ± 25 msgs/s (`0.69 GiB/s`) | 88,150 ns | 216.91 / 306.72 / 358.86 µs | 239.08 / 289.16 µs | 1.0x |
| `64 KiB` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 12.9k ± 294 msgs/s (`0.79 GiB/s`) | 77,326 ns | 163.10 / 203.46 / 250.52 µs | 181.68 / 226.24 µs | 1.1x |
| `64 KiB` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedSpscQueue` | **304k ± 3.2k msgs/s (`18.57 GiB/s`)** | **3,287 ns** | **11.10 / 27.90 / 46.11 µs** | **29.09 / 42.16 µs** | **26.8x** (19.5x lower active RTT) |

#### SPSC Payload-Size Sweep (`64 B` -> `1 MiB`, `bench_payload_sweep.py`)

In `claim_put`/`claim_get` zero-copy mode, producer and consumer touch only an 8-byte sequence header in the shared-memory slot without copying payload bytes (rates labeled `logical` reflect nominal `payload_size * messages_per_second`):

| Payload | `mp.Queue` | `mp.SimpleQueue` | `FixedSpscQueue` (`put`/`get`) | `FixedSpscQueue` (`put`/`get_into`) | `FixedSpscQueue` (`claim_put`/`claim_get` zero-copy) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` | 59.9k msgs/s (`3.66 MiB/s`) | 55.6k msgs/s (`3.39 MiB/s`) | **6.34M msgs/s (`0.38 GiB/s`)** | 936k msgs/s (`0.06 GiB/s`) | 256k msgs/s (`0.02 GiB/s` logical) |
| `1 KiB` | 55.2k msgs/s (`53.87 MiB/s`) | 51.1k msgs/s (`49.88 MiB/s`) | **3.75M msgs/s (`3.57 GiB/s`)** | 831k msgs/s (`0.79 GiB/s`) | 253k msgs/s (`0.24 GiB/s` logical) |
| `64 KiB` | 11.1k msgs/s (`0.68 GiB/s`) | 12.7k msgs/s (`0.77 GiB/s`) | **301k msgs/s (`18.37 GiB/s`)** | 235k msgs/s (`14.33 GiB/s`) | 252k msgs/s (`15.39 GiB/s` logical) |
| `1 MiB` | 782 msgs/s (`0.76 GiB/s`) | 474 msgs/s (`0.46 GiB/s`) | 10.8k msgs/s (`10.54 GiB/s`) | 11.3k msgs/s (`11.02 GiB/s`) | **255k msgs/s (`249.15 GiB/s` logical)** |

#### Python Objects & PEP 574 `PickleBuffer` (`ObjectQueue` vs. `multiprocessing`)

| Workload | Queue | Throughput (median ± IQR) | Active RTT (p50 / p99) | Parked Wake RTT (p50 / p99) | Speedup vs. `mp.Queue` |
| --- | --- | ---: | ---: | ---: | ---: |
| `dict` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 53.1k ± 2.0k msgs/s | 133.46 / 176.12 µs | 144.12 / 184.09 µs | 1.0x |
| `dict` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 51.6k ± 1.7k msgs/s | 81.60 / 119.25 µs | 92.93 / 130.58 µs | 1.0x |
| `dict` SPSC (`1P -> 1C`) | `fast_multiprocessing.ObjectQueue(spsc=True)` | **157k ± 911 msgs/s** | **20.16 / 44.01 µs** | **53.88 / 71.89 µs** | **3.0x** (6.6x lower active RTT) |
| `dict` MPSC (`4P -> 1C`) | `multiprocessing.Queue` | 56.9k ± 3.1k msgs/s | 133.32 / 174.76 µs | 147.36 / 187.21 µs | 1.0x |
| `dict` MPSC (`4P -> 1C`) | `multiprocessing.SimpleQueue` | 76.4k ± 1.2k msgs/s | 80.09 / 119.39 µs | 94.40 / 131.47 µs | 1.3x |
| `dict` MPSC (`4P -> 1C`) | `fast_multiprocessing.ObjectQueue` | **69.4k ± 1.6k msgs/s** | **20.96 / 47.14 µs** | **54.40 / 73.05 µs** | **1.2x** (6.4x lower active RTT) |
| `1 MiB` `PickleBuffer` SPSC | `multiprocessing.Queue` | 456 ± 2.4 msgs/s (`0.45 GiB/s`) | 5,350.02 / 6,335.14 µs | 5,337.66 / 5,956.49 µs | 1.0x |
| `1 MiB` `PickleBuffer` SPSC | `multiprocessing.SimpleQueue` | 469 ± 19 msgs/s (`0.46 GiB/s`) | 2,843.90 / 3,249.45 µs | 3,847.26 / 4,705.62 µs | 1.0x |
| `1 MiB` `PickleBuffer` SPSC | `fast_multiprocessing.ObjectQueue` | **833 ± 8.7 msgs/s (`0.81 GiB/s`)** | **1,799.54 / 2,110.47 µs** | **1,817.44 / 1,982.60 µs** | **1.8x** (3.0x lower active RTT) |
| `1 MiB` `PickleBuffer` SPSC | `fast_multiprocessing.ObjectQueue(spsc=True)` | **8.45k ± 130 msgs/s (`8.25 GiB/s`)** | **406.01 / 529.75 µs** | **417.80 / 482.35 µs** | **18.5x** (13.2x lower active RTT) |

</details>

<details>
<summary><strong>Full Linux x86-64 benchmarks (Debian 12 VM, 2-core Intel Xeon Platinum 8481C, 3 runs)</strong></summary>

On this `2`-vCPU (`2` physical cores × `1` thread/core) cloud VM, `4P -> 1C` MPSC (`5` workers) and `4P -> 4C` MPMC (`8` workers) oversubscribe the VM's cores, capping aggregate multi-worker throughput relative to dedicated cores while `1P -> 1C` pair ping-pong RTT stays `1.41–1.77 µs`.

#### Raw Bytes & Buffers (`--payload-kind bytes`)

| Workload | Queue | Throughput (median ± IQR) | Per-msg | Active RTT (p50 / p99 / p99.9) | Parked Wake RTT (p50 / p99) | Speedup vs. `mp.Queue` |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 180.6k ± 854 msgs/s | 5,538 ns | 76.19 / 95.86 / 186.93 µs | 98.30 / 161.41 µs | 1.0x |
| `64 B` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 253.8k ± 5.2k msgs/s | 3,940 ns | 27.74 / 39.25 / 67.37 µs | 44.60 / 82.09 µs | 1.4x |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.Queue` | **3.31M ± 197k msgs/s** | **302.0 ns** | **1.51 / 2.31 / 9.16 µs** | **16.18 / 37.99 µs** | **18.3x** (50.6x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedQueue` | **3.51M ± 701k msgs/s** | **284.6 ns** | **1.50 / 2.44 / 9.39 µs** | **16.71 / 71.89 µs** | **19.5x** (50.9x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.SpscQueue` | **2.51M ± 191k msgs/s** | **398.9 ns** | **1.77 / 2.68 / 9.62 µs** | **16.14 / 31.76 µs** | **13.9x** (43.0x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedSpscQueue` | **2.37M ± 209k msgs/s** | **421.9 ns** | **1.66 / 2.46 / 10.88 µs** | **16.45 / 40.38 µs** | **13.1x** (46.0x lower active RTT) |
| `64 B` SPSC (`1P -> 1C`) | `FixedSpscQueue` (`put_batch` -> `get_batch_into`) | **101.97M ± 11.60M msgs/s** | **9.81 ns** | — | — | **~565x** |
| `64 B` MPSC (`4P -> 1C`) | `multiprocessing.Queue` | 132.2k ± 8.8k msgs/s | 7,565 ns | 78.62 / 99.83 / 201.62 µs | 100.06 / 170.24 µs | 1.0x |
| `64 B` MPSC (`4P -> 1C`) | `fast_multiprocessing.Queue` | **509k ± 63.0k msgs/s** | **1,964 ns** | **1.42 / 2.40 / 9.64 µs** | **16.26 / 49.57 µs** | **3.9x** (55.2x lower active RTT) |
| `64 B` MPSC (`4P -> 1C`) | `fast_multiprocessing.FixedQueue` | **516k ± 52.1k msgs/s** | **1,937 ns** | **1.50 / 2.44 / 8.92 µs** | **16.78 / 32.18 µs** | **3.9x** (52.4x lower active RTT) |
| `64 B` MPMC (`4P -> 4C`) | `multiprocessing.Queue` | 205.9k ± 13.1k msgs/s | 4,856 ns | 78.85 / 98.31 / 180.00 µs | 100.20 / 178.11 µs | 1.0x |
| `64 B` MPMC (`4P -> 4C`) | `fast_multiprocessing.Queue` | **1.74M ± 119k msgs/s** | **575.2 ns** | **1.41 / 2.34 / 9.81 µs** | **16.34 / 49.10 µs** | **8.4x** (55.9x lower active RTT) |
| `64 B` MPMC (`4P -> 4C`) | `fast_multiprocessing.FixedQueue` | **1.67M ± 208k msgs/s** | **599.2 ns** | **1.56 / 2.38 / 9.44 µs** | **16.62 / 34.00 µs** | **8.1x** (50.5x lower active RTT) |
| `64 KiB` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 22.1k ± 6.6k msgs/s (`1.35 GiB/s`) | 45,258 ns | 121.07 / 260.64 / 485.03 µs | 140.45 / 310.56 µs | 1.0x |
| `64 KiB` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 23.0k ± 5.1k msgs/s (`1.40 GiB/s`) | 43,484 ns | 73.97 / 89.14 / 175.00 µs | 77.90 / 153.52 µs | 1.0x |
| `64 KiB` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedQueue` | **329k ± 111k msgs/s (`20.08 GiB/s`)** | **3,039 ns** | **21.89 / 33.11 / 105.87 µs** | **38.46 / 87.73 µs** | **14.9x** (5.5x lower active RTT) |
| `64 KiB` SPSC (`1P -> 1C`) | `fast_multiprocessing.SpscQueue` | **299k ± 92.4k msgs/s (`18.24 GiB/s`)** | **3,346 ns** | **21.52 / 32.41 / 75.30 µs** | **38.63 / 62.53 µs** | **13.5x** (5.6x lower active RTT) |
| `64 KiB` SPSC (`1P -> 1C`) | `fast_multiprocessing.FixedSpscQueue` | **221k ± 109k msgs/s (`13.46 GiB/s`)** | **4,535 ns** | **22.50 / 33.62 / 110.75 µs** | **38.54 / 66.33 µs** | **10.0x** (5.4x lower active RTT) |

#### SPSC Payload-Size Sweep (`64 B` -> `1 MiB`, `bench_payload_sweep.py`)

In `claim_put`/`claim_get` zero-copy mode, producer and consumer touch only an 8-byte sequence header in the shared-memory slot without copying payload bytes (rates labeled `logical` reflect nominal `payload_size * messages_per_second`):

| Payload | `mp.Queue` | `mp.SimpleQueue` | `FixedSpscQueue` (`put`/`get`) | `FixedSpscQueue` (`put`/`get_into`) | `FixedSpscQueue` (`claim_put`/`claim_get` zero-copy) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` | 195k msgs/s (`0.01 GiB/s`) | 293k msgs/s (`0.02 GiB/s`) | **4.83M msgs/s (`0.29 GiB/s`)** | 2.69M msgs/s (`0.16 GiB/s`) | 598k msgs/s (`0.04 GiB/s` logical) |
| `1 KiB` | 162k msgs/s (`0.15 GiB/s`) | 257k msgs/s (`0.25 GiB/s`) | **8.30M msgs/s (`7.92 GiB/s`)** | 1.84M msgs/s (`1.75 GiB/s`) | 594k msgs/s (`0.57 GiB/s` logical) |
| `64 KiB` | 26.3k msgs/s (`1.61 GiB/s`) | 27.4k msgs/s (`1.67 GiB/s`) | 204k msgs/s (`12.48 GiB/s`) | 255k msgs/s (`15.55 GiB/s`) | **575k msgs/s (`35.08 GiB/s` logical)** |
| `1 MiB` | 944 msgs/s (`0.92 GiB/s`) | 998 msgs/s (`0.97 GiB/s`) | 13.3k msgs/s (`12.97 GiB/s`) | 13.4k msgs/s (`13.13 GiB/s`) | **588k msgs/s (`574.51 GiB/s` logical)** |

#### Python Objects & PEP 574 `PickleBuffer` (`ObjectQueue` vs. `multiprocessing`)

| Workload | Queue | Throughput (median ± IQR) | Active RTT (p50 / p99) | Parked Wake RTT (p50 / p99) | Speedup vs. `mp.Queue` |
| --- | --- | ---: | ---: | ---: | ---: |
| `dict` SPSC (`1P -> 1C`) | `multiprocessing.Queue` | 183k ± 6.4k msgs/s | 53.33 / 69.49 µs | 74.81 / 150.36 µs | 1.0x |
| `dict` SPSC (`1P -> 1C`) | `multiprocessing.SimpleQueue` | 265k ± 6.2k msgs/s | 25.77 / 35.53 µs | 41.04 / 72.85 µs | 1.4x |
| `dict` SPSC (`1P -> 1C`) | `fast_multiprocessing.ObjectQueue` | **439k ± 6.5k msgs/s** | **6.88 / 14.56 µs** | **23.91 / 100.40 µs** | **2.4x** (7.8x lower active RTT) |
| `dict` SPSC (`1P -> 1C`) | `fast_multiprocessing.ObjectQueue(spsc=True)` | **419k ± 8.0k msgs/s** | **7.26 / 14.97 µs** | **24.29 / 79.13 µs** | **2.3x** (7.3x lower active RTT) |
| `dict` MPSC (`4P -> 1C`) | `multiprocessing.Queue` | 150k ± 7.6k msgs/s | 53.09 / 69.14 µs | 74.32 / 119.24 µs | 1.0x |
| `dict` MPSC (`4P -> 1C`) | `multiprocessing.SimpleQueue` | 230k ± 2.0k msgs/s | 25.92 / 36.48 µs | 41.76 / 98.13 µs | 1.5x |
| `dict` MPSC (`4P -> 1C`) | `fast_multiprocessing.ObjectQueue` | **204k ± 4.0k msgs/s** | **6.89 / 14.67 µs** | **24.33 / 44.72 µs** | **1.4x** (7.7x lower active RTT) |
| `1 MiB` `PickleBuffer` SPSC | `multiprocessing.Queue` | 762 ± 244 msgs/s (`0.74 GiB/s`) | 3,813.65 / 5,140.24 µs | 3,778.22 / 4,541.58 µs | 1.0x |
| `1 MiB` `PickleBuffer` SPSC | `multiprocessing.SimpleQueue` | 945 ± 31 msgs/s (`0.92 GiB/s`) | 1,654.40 / 2,052.60 µs | 1,689.93 / 2,100.17 µs | 1.2x |
| `1 MiB` `PickleBuffer` SPSC | `fast_multiprocessing.ObjectQueue` | **1.09k ± 19 msgs/s (`1.07 GiB/s`)** | **1,518.56 / 1,823.61 µs** | **1,523.86 / 2,066.86 µs** | **1.4x** (2.5x lower active RTT) |
| `1 MiB` `PickleBuffer` SPSC | `fast_multiprocessing.ObjectQueue(spsc=True)` | **11.37k ± 142 msgs/s (`11.10 GiB/s`)** | **496.92 / 689.29 µs** | **641.18 / 731.67 µs** | **14.9x** (7.7x lower active RTT) |

</details>

**Idle CPU & memory tradeoff:** Periodically checking Python signals keeps a blocked consumer around `0.24–0.33%` of one core on Linux `futex` (`0.24–0.27%` Xeon, `0.32–0.33%` EPYC) and `0.38–0.40%` on macOS `ulock` (vs. `0.03–0.04%` for `multiprocessing.Queue`), and rings allocate a fixed `capacity * slot_size` bytes of shared memory up front.

**Reproduce locally:**

```bash
# Full matrix (5 runs per workload; writes benchmarks/results/release-0.1.0-*.json)
python benchmarks/run_release_matrix.py 5

# Or individual steady-state workloads (add --pin-cpus auto on Linux):
python benchmarks/bench_queues.py --topology spsc --payload-size 64 --min-duration 1.0 --capacity 4096 --slot-size 64
python benchmarks/bench_queues.py --topology spsc --payload-kind dict --payload-size 64 --min-duration 1.0 --capacity 4096 --slot-size 512
python benchmarks/bench_queues.py --topology spsc --payload-kind oob --payload-size 1048576 --min-duration 1.0 --capacity 32 --slot-size 1052672
python benchmarks/bench_payload_sweep.py --payload-sizes 64,1024,65536,1048576 --min-duration 0.5
python benchmarks/bench_batch.py --queue fixed-spsc --mode packed --payload-size 64 --min-duration 1.0 --capacity 16384 --batch-size 8192
python benchmarks/bench_idle_cpu.py --duration 3.0 --timeout 0.5

# Optional PyTorch benchmarks (requires torch installed):
python benchmarks/bench_torch.py --workload all --payload-sizes 64,65536,1048576 --topology spsc --min-duration 1.0
python benchmarks/bench_torch.py --workload batch_dict --payload-sizes 64,65536 --topology mpsc --min-duration 1.0
python benchmarks/bench_queues.py --topology spsc --payload-kind tensor_fresh --payload-size 65536 --slot-size 131072 --min-duration 1.0
```

## Good to Know in Production

- **Shared-memory sizing and cleanup:** Each queue maps ~`capacity * slot_size` bytes (`capacity` must be a power of two: `>= 2` for MPMC queues, `>= 1` for SPSC queues). Only the process that creates the queue unlinks its segment, and only during normal teardown — `SIGKILL`, crashes, and `os._exit()` (which `multiprocessing` workers use to exit) skip destructors and leak segments (`/dev/shm/fmp_*` on Linux; invisible until reboot on macOS). Always create queues in your long-lived parent process. In Docker, remember `/dev/shm` defaults to `64 MiB`, so pass `--shm-size` for large rings. See [Shared-memory lifetime and sizing](docs/usage.md#shared-memory-lifetime-and-sizing).
- **Closing and draining:** `close()` marks the shared ring closed across all attached processes. Producers immediately raise `RuntimeError`, while consumers keep draining any already-queued items before raising `RuntimeError`. On MPMC queues (`Queue`, `FixedQueue`), only call `close()` after every producer's `put()` call has returned.
- **SPSC discipline and exclusive claims:** `SpscQueue` and `FixedSpscQueue` skip runtime ownership locks on the hot path, so make sure at most one producer and one consumer access an SPSC instance concurrently. While a `claim_get()` or `claim_put()` view is active on a handle, calling other consumer or producer methods on that same handle raises `RuntimeError` — exit the `with` block (or release the view) first.
- **Trust boundary, snapshots, and crashes:** Because `ObjectQueue` uses Python's `pickle`, only share it with trusted local processes. `qsize()`, `empty()`, and `full()` are concurrent point-in-time snapshots. Version `0.1` provides IPC queues (not process pools or task supervisors) and does not reclaim a slot held by a worker killed mid-operation via `SIGKILL`.

## Documentation & Development

- [Usage guide](docs/usage.md): full API signatures, batching rules, zero-copy `SlotReadView`/`SlotWriteView` details, `ObjectQueue` internals, and tuning tips.
- [Benchmark results & methodology](benchmarks/results/README.md): JSON schema and raw 0.1.0 captures.
- [Changelog](CHANGELOG.md) and [Release guide](docs/releasing.md): wheel/sdist build and platform validation.
- [Contributing guide](CONTRIBUTING.md): 7-layer verification stack (`cargo fmt`, `clippy`, Miri, Loom, Hypothesis, `mypy --strict`, `stubtest`, `cargo-mutants`).

To build and verify locally from a checkout:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --group dev
python -m maturin develop --release --locked
python scripts/verify.py --tier fast
```

## License

Distributed under the [MIT License](LICENSE).
