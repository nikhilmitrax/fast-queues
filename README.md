# fast-multiprocessing

Rust-backed shared-memory queues for ultra-low-latency IPC between local Python
processes on **Linux x86-64** and **macOS Apple Silicon**.

`fast-multiprocessing` targets the queue hot path with lock-free POSIX
shared-memory rings, double-mapped virtual-memory wraparound, 128-byte
cache-line isolation, cross-process kernel parking (`futex` on Linux x86-64,
`os_sync_wait_on_address` / `__ulock_wait` on macOS), zero-copy `memoryview`
slot claims, and an optional zero-dependency `ObjectQueue` built on Python's
`pickle` protocol 5 (`PickleBuffer`).

## Highlights

- **Clean, unified interface** across all four native byte-ring classes
  (`Queue`, `SpscQueue`, `FixedQueue`, `FixedSpscQueue`): `put`, `get`,
  `get_into`, `put_many`, `get_many`, `put_batch`, `get_batch_into`,
  zero-copy `claim_get`, plus `claim_put` on SPSC queues (`SpscQueue`,
  `FixedSpscQueue`).
- **`ObjectQueue` for Python objects**: protocol-5 `pickle` wrapper with
  out-of-band `PickleBuffer` support (e.g. `numpy.ndarray`, `bytearray`) and
  zero runtime dependencies.
- **Hardware & OS tuned for Linux x86-64 and Apple Silicon**:
  - 128-byte cache-line padding separating read-mostly metadata, producer
    cursors, consumer cursors, and MPMC slot sequence states.
  - Double-mapped virtual ring buffers (`PROT_NONE` + adjacent `MAP_FIXED`
    aliases) turning wraparound batches into single contiguous `memcpy` calls.
  - Cross-process kernel futex / ulock parking (~0% CPU when idle, prompt
    `Ctrl-C` / `SIGINT` interruptibility, zero syscalls when active).
- **Pickleable descriptors** for Python `multiprocessing` `spawn` (and
  `fork`-safe `shm_unlink` ownership tracking).
- **Typed CPython 3.11-3.14 wheels** for Linux `x86_64` (`manylinux_2_28`) and
  macOS 11+ (`arm64`).

## Performance

Release-build measurements on both supported targets use `spawn` workers, run an
untimed warmup before a `multiprocessing.Barrier`, time worker-internal
steady-state `perf_counter_ns` across `>= 1.0 s` (`>= 0.5 s` on multi-mode sweeps,
excluding process startup and `join()`), and report **median (± IQR)**:

- **Linux x86-64**: GitHub Actions `ubuntu-24.04` VM (`AMD EPYC 7763`, `2` vCPUs —
  `1` physical core × `2` SMT threads, `Linux 7.0.0-1017-azure`, `/dev/shm` `tmpfs`,
  CPython `3.13.18`, **3 runs**; raw results in
  [`benchmarks/results/linux-x86_64/release-0.1.0-*.json`](benchmarks/results/README.md);
  bare-metal Linux hosts can also pass `--pin-cpus auto`).
- **macOS Apple Silicon**: **Apple M4 Pro** (`14` logical CPUs, `macOS 27.2` /
  `Darwin 27.2.0`, CPython `3.13.13`, unpinned P-core scheduling, **5 runs**; raw
  results in [`benchmarks/results/release-0.1.0-*.json`](benchmarks/results/README.md)).

Latency metrics across tables use two two-process topologies:

- **Active RTT (`p50 / p99 / p99.9`)**: two-process (`1P -> 1C`, single
  requester and echo worker) back-to-back ping-pong over up to `100,000` samples
  (userspace hot spin path), including on multi-worker rows.
- **Parked Wake RTT (`p50 / p99`)**: two-process (`1P -> 1C`) ping-pong paced
  with `300 µs` quiet gaps exceeding `FAST_SPIN_ITERS`, forcing actual kernel
  `futex` / `ulock` wakeups.

| Workload (64-byte records unless noted) | Linux x86-64 (`2-vCPU EPYC 7763`) | macOS arm64 (`14-core M4 Pro`) |
| --- | ---: | ---: |
| `FixedSpscQueue.put_batch` -> `get_batch_into` | **228.07M ± 2.03M msgs/s** (`4.38 ns/msg`, `13.59 GiB/s`) | **1.19B ± 9.1M msgs/s** (`0.84 ns/msg`, `70.80 GiB/s`) |
| `SpscQueue.put_batch` -> `get_batch_into` | **221.64M ± 1.02M msgs/s** (`4.51 ns/msg`, `13.21 GiB/s`) | **1.03B ± 7.4M msgs/s** (`0.98 ns/msg`, `61.10 GiB/s`) |
| `Queue` (4-producer MPSC `put_batch`) | **21.46M ± 67.6k msgs/s** (`46.60 ns/msg`, `1.28 GiB/s`) | **28.21M ± 1.06M msgs/s** (`35.45 ns/msg`, `1.68 GiB/s`) |
| Single-message SPSC (`SpscQueue` / `FixedSpscQueue`) | **5.92–6.31M msgs/s** (`0.61–0.62 µs` active RTT p50) | **27.51–27.92M msgs/s** (`0.21 µs` active RTT p50) |
| Zero-copy `64 KiB` `claim_get` / `claim_put` (`FixedSpscQueue`) | **301k** / **221k msgs/s** (**18.40** / **13.49 GiB/s** logical) | **1.58M** / **970k msgs/s** (**96.56** / **59.19 GiB/s** logical) |
| Reusable `64 KiB` `put(buffer)` / `get_into(buffer)` | **249k–311k msgs/s** (`15.17–18.97 GiB/s`) | **680k–736k msgs/s** (`41.53–44.92 GiB/s`) |
| Blocked consumer idle CPU (`get(timeout=0.5)`) | **0.32–0.33% of one core** (vs. `0.03%` `mp.Queue`) | **0.38–0.40% of one core** (vs. `0.03%` `mp.Queue`) |

### Comparison vs. Python `multiprocessing`

Side-by-side `spawn` benchmarks against stdlib `multiprocessing.Queue` and
`multiprocessing.SimpleQueue`, using the methodology above:

#### Linux x86-64 (`ubuntu-24.04`, 2-vCPU AMD EPYC 7763)

On this `2`-vCPU (`1` core × `2` SMT threads) runner, `4P -> 1C` MPSC (`5`
workers) and `4P -> 4C` MPMC (`8` workers) oversubscribe the VM's hardware
threads, reducing aggregate multi-worker throughput relative to dedicated cores
while keeping active ping-pong RTT at `0.58–0.60 µs`.

##### Raw Bytes & Buffers (`--payload-kind bytes`)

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

##### SPSC Payload-Size Sweep (`64 B` -> `1 MiB`, `bench_payload_sweep.py`)

In `claim_put`/`claim_get` zero-copy mode, producer and consumer touch only an
8-byte sequence header in the shared-memory slot without copying payload bytes
(rates labeled `logical` reflect nominal `payload_size * messages_per_second`):

| Payload | `mp.Queue` | `mp.SimpleQueue` | `FixedSpscQueue` (`put`/`get`) | `FixedSpscQueue` (`put`/`get_into`) | `FixedSpscQueue` (`claim_put`/`claim_get` zero-copy) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` | 59.9k msgs/s (`3.66 MiB/s`) | 55.6k msgs/s (`3.39 MiB/s`) | **6.34M msgs/s (`0.38 GiB/s`)** | 936k msgs/s (`0.06 GiB/s`) | 256k msgs/s (`0.02 GiB/s` logical) |
| `1 KiB` | 55.2k msgs/s (`53.87 MiB/s`) | 51.1k msgs/s (`49.88 MiB/s`) | **3.75M msgs/s (`3.57 GiB/s`)** | 831k msgs/s (`0.79 GiB/s`) | 253k msgs/s (`0.24 GiB/s` logical) |
| `64 KiB` | 11.1k msgs/s (`0.68 GiB/s`) | 12.7k msgs/s (`0.77 GiB/s`) | **301k msgs/s (`18.37 GiB/s`)** | 235k msgs/s (`14.33 GiB/s`) | 252k msgs/s (`15.39 GiB/s` logical) |
| `1 MiB` | 782 msgs/s (`0.76 GiB/s`) | 474 msgs/s (`0.46 GiB/s`) | 10.8k msgs/s (`10.54 GiB/s`) | 11.3k msgs/s (`11.02 GiB/s`) | **255k msgs/s (`249.15 GiB/s` logical)** |

##### Python Objects & PEP 574 `PickleBuffer` (`ObjectQueue` vs. `multiprocessing`)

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

#### macOS Apple Silicon (14-core Apple M4 Pro)

##### Raw Bytes & Buffers (`--payload-kind bytes`)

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

##### SPSC Payload-Size Sweep (`64 B` -> `1 MiB`, `bench_payload_sweep.py`)

Shows the transition from per-message overhead (`<= 1 KiB`) to memory-bandwidth
copying (`>= 64 KiB`). In `claim_put`/`claim_get` zero-copy mode, producer and
consumer read/write an 8-byte sequence header directly inside the shared-memory
slot without copying payload bytes:

| Payload | `mp.Queue` | `mp.SimpleQueue` | `FixedSpscQueue` (`put`/`get`) | `FixedSpscQueue` (`put`/`get_into`) | `FixedSpscQueue` (`claim_put`/`claim_get` zero-copy) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `64 B` | 216k msgs/s (`0.01 GiB/s`) | 362k msgs/s (`0.02 GiB/s`) | **27.37M msgs/s (`1.63 GiB/s`)** | 5.21M msgs/s (`0.31 GiB/s`) | 2.20M msgs/s (`0.13 GiB/s`) |
| `1 KiB` | 195k msgs/s (`0.19 GiB/s`) | 329k msgs/s (`0.31 GiB/s`) | **16.65M msgs/s (`15.87 GiB/s`)** | 4.63M msgs/s (`4.41 GiB/s`) | 2.26M msgs/s (`2.16 GiB/s`) |
| `64 KiB` | 54.6k msgs/s (`3.33 GiB/s`) | 66.4k msgs/s (`4.05 GiB/s`) | **701k msgs/s (`42.79 GiB/s`)** | 678k msgs/s (`41.38 GiB/s`) | **2.21M msgs/s (`134.66 GiB/s` logical)** |
| `1 MiB` | 5.73k msgs/s (`5.60 GiB/s`) | 5.89k msgs/s (`5.75 GiB/s`) | 56.5k msgs/s (`55.16 GiB/s`) | **56.9k msgs/s (`55.58 GiB/s`)** | **2.23M msgs/s (`2,179 GiB/s` logical)** |

##### Python Objects & PEP 574 `PickleBuffer` (`ObjectQueue` vs. `multiprocessing`)

Apples-to-apples serialization comparing structured Python `dict` messages and
`1 MiB` PEP 574 out-of-band `PickleBuffer` payloads (`--payload-kind oob`):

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

**Why the gap exists (and tradeoffs):**

- Stdlib `multiprocessing.Queue` spawns a background feeder thread per producer,
  serializes with `pickle` (without out-of-band `PickleBuffer` framing), acquires
  POSIX semaphores/locks, and copies payloads through OS pipes (`write`/`read`
  syscalls per message).
- Native `fast-multiprocessing` queues bypass `pickle`, feeder threads, and
  kernel syscalls on active transfers by copying directly into a lock-free
  shared-memory ring (parking via `futex` / `ulock` only when empty or full).
- Even with full Python object pickling (`ObjectQueue`), avoiding pipes and
  feeder threads plus unpickling zero-copy from `claim_get()` keeps active RTT
  ~6.4–9.5x lower on small dicts, while `ObjectQueue(spsc=True)` reaches
  **8.25 GiB/s** (`18.5x` throughput, `13.2x` lower active RTT) on the 2-vCPU
  Linux runner and **48.8 GiB/s** (`8.8x` throughput) on Apple M4 Pro for
  `1 MiB` PEP 574 `PickleBuffer` payloads by framing out-of-band buffers into the
  ring slot instead of flattening and copying through pipes.
- **Tradeoff:** `fast-multiprocessing` rings preallocate fixed `capacity * slot_size`
  shared memory, and periodic signal checks keep blocked-idle CPU around
  ~0.32–0.40% of a core (`0.32–0.33%` on Linux `futex`, `0.38–0.40%` on macOS
  `ulock`, vs. ~0.03% for `multiprocessing.Queue`). Keep using stdlib
  `multiprocessing.Queue` when individual messages have unbounded sizes or
  transfer OS file descriptors/handles via `multiprocessing.reduction`.

**Reproduce locally:**

```bash
# Full matrix (5 runs per workload; writes benchmarks/results/release-0.1.0-*.json)
python benchmarks/run_release_matrix.py 5

# Or individual auto-calibrated steady-state workloads (add --pin-cpus auto on Linux):
python benchmarks/bench_queues.py --topology spsc --payload-size 64 --min-duration 1.0 --capacity 4096 --slot-size 64
python benchmarks/bench_queues.py --topology spsc --payload-kind dict --payload-size 64 --min-duration 1.0 --capacity 4096 --slot-size 512
python benchmarks/bench_queues.py --topology spsc --payload-kind oob --payload-size 1048576 --min-duration 1.0 --capacity 32 --slot-size 1052672
python benchmarks/bench_payload_sweep.py --payload-sizes 64,1024,65536,1048576 --min-duration 0.5
python benchmarks/bench_batch.py --queue fixed-spsc --mode packed --payload-size 64 --min-duration 1.0 --capacity 16384 --batch-size 8192
python benchmarks/bench_idle_cpu.py --duration 3.0 --timeout 0.5
```

## Requirements

| Component | Supported target |
| --- | --- |
| Python | CPython 3.11-3.14 |
| Operating system | Linux `x86_64` (`manylinux_2_28` / glibc 2.28+) and macOS 11+ (`arm64`) |
| Process start method | `spawn`, `forkserver`, `fork` (all tested) |
| Payloads | `bytes`, any contiguous `Buffer` (`bytearray`, `memoryview`, `numpy`), or arbitrary Python objects via `ObjectQueue` |

## Installation

Install a published wheel:

```bash
python -m pip install fast-multiprocessing
```

Or build from source with a stable Rust toolchain:

```bash
python -m pip install .
```

## Quick Start

### 1. Multi-producer / multi-consumer byte & buffer queue

`put()` accepts `bytes` or any contiguous buffer-protocol object (`bytearray`,
`memoryview`, `array`, `numpy.ndarray`):

```python
from fast_multiprocessing import Queue

with Queue(capacity=4096, slot_size=4096) as queue:
    queue.put(b"hello")
    queue.put(bytearray(b"buffer-input"))
    assert queue.get() == b"hello"

    scratch = bytearray(64)
    n = queue.get_into(scratch)
    assert scratch[:n] == b"buffer-input"
```

Queue handles are pickleable and can be passed directly to spawned processes;
see [`examples/spawn_queue.py`](examples/spawn_queue.py).

### 2. Packed billion-message/s batches

`put_batch()` and `get_batch_into()` infer record stride automatically from
`record_size` / `slot_size` (or from 2D `memoryview` row shapes):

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

### 3. True zero-copy shared-memory slot views

Read or write payloads directly inside the shared-memory ring without copying:

```python
from fast_multiprocessing import SpscQueue

with SpscQueue(capacity=1024, slot_size=65536) as queue:
    with queue.claim_put(5) as dst:
        dst[:] = b"world"

    with queue.claim_get() as src:
        assert bytes(src) == b"world"
```

### 4. Arbitrary Python objects (`ObjectQueue`)

```python
from fast_multiprocessing import ObjectQueue

with ObjectQueue(capacity=512, slot_size=65536, spsc=True) as queue:
    queue.put({"task": 1, "values": [10, 20, 30]})
    assert queue.get() == {"task": 1, "values": [10, 20, 30]}
```

## Choose a Queue

| Queue | Topology | Record shape | Recommended use |
| --- | --- | --- | --- |
| `Queue` | MPMC | Variable (`<= slot_size`) | General-purpose variable-length bytes or buffers. |
| `FixedQueue` | MPMC | Fixed (`== record_size`) | Fixed-size records with multiple producers or consumers. |
| `SpscQueue` | SPSC | Variable (`<= slot_size`) | Fastest variable-length queue for 1 producer and 1 consumer; supports `claim_put`. |
| `FixedSpscQueue` | SPSC | Fixed (`== record_size`) | Highest raw throughput when fixed records and SPSC ownership fit; supports `claim_put`. |
| `ObjectQueue` | MPMC or SPSC (`spsc=True`) | Pickled Python objects (`<= slot_size`) | Ergonomic Python objects + PEP 574 out-of-band buffers (`PickleBuffer`). |

SPSC queues intentionally omit runtime ownership locking on the hot path; ensure
at most one producer and one consumer use an SPSC instance concurrently.

## Documentation

- [Usage guide](docs/usage.md): unified API reference, batching, zero-copy
  claims, `ObjectQueue`, tuning, and lifecycle semantics.
- [Changelog](CHANGELOG.md) and [release guide](docs/releasing.md): release
  validation for Linux x86-64 and macOS arm64 wheels.
- [Contributing guide](CONTRIBUTING.md): local setup, clippy/test gates, and
  benchmarking workflow.

## Development

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install maturin
python -m maturin develop --release

cargo fmt --check
cargo clippy --locked -- -D warnings
cargo test --locked
python -m unittest discover -s tests -p 'test*.py' -v
```

## Limitations

- The library provides IPC queues, not process pools or task supervisors.
- MPMC queues (`Queue`, `FixedQueue`) require a power-of-two `capacity >= 2`;
  SPSC queues (`SpscQueue`, `FixedSpscQueue`) support any power-of-two
  `capacity >= 1`.
- SPSC single-owner discipline is the caller's responsibility.
- Abrupt process termination (`SIGKILL` / crash) while holding an uncommitted
  ring slot has no crash-recovery reclamation in version 0.1.
- `qsize()`, `empty()`, and `full()` are concurrent snapshots.
- `close()` closes the shared ring globally for all attached processes
  (producers reject immediately; consumers drain queued items before raising
  `RuntimeError`). On MPMC queues, close only after producers' `put()` calls
  have returned.
- SPSC claims are exclusive per handle: while a `claim_get()` / `claim_put()`
  view is active, other consumer / producer methods on that handle raise
  `RuntimeError`.
- Shared-memory segments are unlinked by the creating process on normal
  teardown only; `SIGKILL`, crashes, and `os._exit()` (used by `multiprocessing`
  workers) leak them. Size `/dev/shm` for your rings in containers (Docker
  defaults to 64 MiB). See the
  [usage guide](docs/usage.md#shared-memory-lifetime-and-sizing).

## License

Distributed under the [MIT License](LICENSE).
