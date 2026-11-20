# Benchmark Results

This directory stores the macOS Apple Silicon (`release-0.1.0-*.json`),
Linux x86-64 AMD EPYC (`linux-x86_64/release-0.1.0-*.json`), and
Linux x86-64 Intel Xeon (`linux-x86_64-xeon/release-0.1.0-*.json`) 0.1.0 release
benchmark captures that back the tables in [the root README](../../README.md),
alongside historical pre-0.1.0 optimization runs (`local-*.json`).

## Methodology & JSON Schema

Every throughput benchmark uses an untimed warmup followed by a
`multiprocessing.Barrier` across all producer and consumer workers:

1. **Warmup + barrier:** Workers fault shared-memory pages and warm Python
   loops before entering the timed window. Because warmup counts divide evenly
   across producers and consumers, the ring is empty at the barrier.
2. **Worker-internal steady-state timing:** Each worker records
   `time.perf_counter_ns()` immediately before and after its timed transfer loop,
   excluding process startup, interpreter teardown, and `process.join()`.
3. **Auto-calibrated durations (`--min-duration`):** Rather than fixing a
   constant message count across queues that span 4+ orders of magnitude in
   speed, each queue auto-calibrates its message count so steady-state transfers
   run for at least `--min-duration` seconds (`1.0 s` for core queue and batch
   workloads, `0.5 s` for multi-mode payload/buffer sweeps).
4. **Statistical aggregation:** Each release workload runs **5 times** on macOS
   (**3 times** on the Linux x86-64 VMs). Every
   `release-0.1.0-*.json` file stores `cpu_brand`, `os_kernel`, `machine`,
   `platform`, `python`, `command`, `repeats`, all raw `runs`, and a `summary`
   array reporting `median`, `iqr`, `q25`, `q75`, `min`, `max`, and `mean` across
   repeats.
5. **Dual RTT latency regimes:**
   - **Active ping-pong RTT (`roundtrip_p50_us`, `roundtrip_p99_us`,
     `roundtrip_p999_us`):** Back-to-back request/response echoes over up to
     `100,000` samples after warmup, measuring the hot userspace path.
   - **Parked kernel-wakeup RTT (`parked_rtt_p50_us`, `parked_rtt_p99_us`,
     `parked_rtt_p999_us`):** Ping-pongs paced with `300 µs` quiet gaps
     (`--parked-idle-us 300.0`) exceeding `FAST_SPIN_ITERS`, forcing actual
     kernel `futex` / `ulock` wakeups.
   - *(Note: unthrottled one-way firehose latency was retired because an
     unpaced producer filling a `capacity=4096` ring measures Little's Law queue
     residence time `capacity / rate` rather than queue overhead.)*
6. **CPU pinning (`--pin-cpus`):** On Linux (`os.sched_setaffinity`), `--pin-cpus`
   supports explicit core lists or `auto` (physical cores before SMT siblings).
   macOS runs unpinned under OS P-core scheduling.
7. **Payload coverage:** In addition to raw `bytes` and structured `dict`
   objects, `bench_queues.py --payload-kind oob` benchmarks a stdlib-only
   `OobPayload` emitting PEP 574 `PickleBuffer` views (`1 MiB`), and
   `bench_payload_sweep.py` sweeps `64 B` -> `1 KiB` -> `64 KiB` -> `1 MiB`
   across copy, reusable-buffer, and zero-copy `claim_put`/`claim_get` paths.

## 0.1.0 release measurements

All three capture sets include all 14 `release-0.1.0-*.json` suites (including
`bench_idle_cpu.py`, `bench_payload_sweep.py`, and `--payload-kind oob`), with
`README.md` reporting the `median` (± `iqr`) from each file's `summary` block:

- `release-0.1.0-*.json` (14 files): **Apple M4 Pro** (`14` logical CPUs,
  `Darwin 27.2.0`, CPython `3.13.13`, `python benchmarks/run_release_matrix.py 5`).
- `linux-x86_64/release-0.1.0-*.json` (14 files): GitHub Actions `ubuntu-24.04`
  runner (`AMD EPYC 7763 64-Core Processor`, `2` vCPUs / `1` core × `2` SMT
  threads, `Linux 7.0.0-1017-azure`, `/dev/shm` `tmpfs`, CPython `3.13.18`,
  `python benchmarks/run_release_matrix.py 3`).
- `linux-x86_64-xeon/release-0.1.0-*.json` (14 files): Debian 12 cloud VM
  (`Intel(R) Xeon(R) Platinum 8481C`, `2` vCPUs / `2` cores × `1` thread per
  core, `Linux 6.12.105+`, `/dev/shm` `tmpfs`, CPython `3.11.2`,
  `python benchmarks/run_release_matrix.py 3`).

## Historical optimization runs

The `local-*.json` files below were recorded during development, before the 0.1.0 API consolidation. Several mention APIs that no longer exist (`put_from`, `put_many_from`, `put_many_repeated`, `get_many_into*`, `get_many_fixed_into_count_unchecked`); their current equivalents are `put(buffer)`, `put_batch`, `put_many([payload] * n)`, and `get_batch_into(..., lengths=..., check=...)`. Treat them as a record of how the design evolved, not as 0.1.0 performance claims.

Recorded local runs:

- `local-baseline.json`: 10,000-message SPSC baseline with 64-byte payloads, including `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-spsc-64b.json`: 100,000-message SPSC topology run with 64-byte payloads, including `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-spsc-packed-threshold-64b-50m.json`: focused 50 million-message current-vs-`9b4e921` comparison for `SpscQueue` packed fixed-size reusable-buffer mode, covering the guarded 256-record path and 4096-record packed-copy path.
- `local-mpsc-64b.json`: 20,000-message MPSC topology run with 64-byte payloads.
- `local-mpmc-64b.json`: 20,000-message MPMC topology run with 64-byte payloads.
- `local-spsc-payload-sweep.json`: SPSC sweep covering 8 B, 64 B, 1 KiB, 4 KiB, and 64 KiB payloads.
- `local-get-into-64k.json`: receive-side comparison of normal `get()` versus reusable-buffer `get_into(bytearray)` and `get_into(memoryview(bytearray))` for 64 KiB payloads; current harness records queue family so `Queue`, `SpscQueue`, `FixedQueue`, and `FixedSpscQueue` paths can be compared directly.
- `local-put-from-64k.json`: producer-side comparison of prebuilt `bytes`, `put(bytes(bytearray))`, reusable-buffer `put_from(bytearray)`, packed batch producer paths, and explicit repeated-payload batches for 64 KiB payloads; current harness records queue family so `Queue`, `SpscQueue`, `FixedQueue`, and `FixedSpscQueue` paths can be compared directly.
- `local-batch-64b.json`: SPSC comparison of single-message `put()`/`get()`, batched `put_many()`/`get_many()`, packed fixed-size `put_many_from()` producer batches, slot-strided reusable-buffer receives, packed reusable-buffer receives, and unchecked fixed-record receives for 64-byte payloads, including `Queue`, `SpscQueue`, and `FixedSpscQueue`; fixed-record modes use the payload-sized default slot size.
- `local-packed-batch-64b-5m.json`: focused 5 million-message SPSC comparison of packed fixed-size `put_many_from()` with slot-strided `get_many_into_count()`, packed `get_many_into_packed_count()`, and unchecked fixed-record `get_many_fixed_into_count_unchecked()` receive paths for `Queue`, `SpscQueue`, and `FixedSpscQueue`, using fixed 64-byte slots.
- `local-fixed-slot-batch-64b-10m.json`: focused 10 million-message SPSC run of packed fixed-size `put_many_from()` with unchecked fixed-record receives, 64-byte slots, and 256-record batches for `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-queue-mpsc-claim-limit-64b-100m.json`: focused 100 million-message `Queue` 4-producer/1-consumer comparison for packed 64-byte payloads at capacity 8192 with 4096-record caller batches; `producer_claim_limit=32` averaged 100.5 million messages/s versus 25.8 million for the default unlimited producer claim.
- `local-queue-auto-claim-limit-64b-100m.json`: focused 100 million-message `Queue` comparison after changing the default `producer_claim_limit=None` to use an internal 64-record cap; the default averaged 142.5 million messages/s for 4-producer/1-consumer packed 64-byte batches versus 21.6 million for explicit unlimited, and averaged 272.0 million messages/s for SPSC packed batches versus 175.1 million for explicit unlimited.
- `local-fixed-queue-batch-64b-10m.json`: focused 10 million-message fixed-record MPMC comparison of `Queue` and `FixedQueue`, 64-byte records, and 256-record batches.
- `local-fixed-queue-single-64b-300k.json`: focused 300,000-message current-vs-`4fa799e` comparison of single-record `FixedQueue` SPSC and MPSC throughput with 64-byte records and capacity 1024, after specializing fixed single put/get paths.
- `local-fixed-queue-mpsc-batch-tuning-64b-100m.json`: focused 100 million-message `FixedQueue` 4-producer/1-consumer tuning run for packed 64-byte fixed records at capacity 8192; 64-record producer batches averaged 90.9 million messages/s versus 26.1 million for 4096-record producer batches.
- `local-fixed-queue-mpsc-claim-limit-64b-100m.json`: focused 100 million-message `FixedQueue` 4-producer/1-consumer comparison for packed 64-byte fixed records at capacity 8192 with 4096-record caller batches; `producer_claim_limit=32` averaged 97.0 million messages/s versus 24.4 million for the former unlimited default producer claim.
- `local-fixed-repeated-batch-64b-50m.json`: focused 50 million-message current-vs-`de25535` comparison for repeated fixed-record `put_many([payload] * batch_size)` workloads; `FixedSpscQueue` reusable-buffer receives improved from 94.1 million to 104.6 million messages/s locally.
- `local-fixed-single-owner-repeated-batch-64b-50m.json`: focused 50 million-message current-vs-`964ef76` comparison after keeping a single Python owner for all-repeated fixed-record `put_many([payload] * batch_size)` batches; `FixedSpscQueue` count-only reusable-buffer receives improved from 105.0 million to 117.1 million messages/s mean locally.
- `local-general-repeated-api-64b-200m.json`: focused 200 million-message `Queue` and `SpscQueue` comparison of repeated 64-byte payloads at capacity 8192 with 4096-record batches; explicit `put_many_repeated(data, count)` averaged 141.5 million messages/s for `Queue` and 105.3 million messages/s for `SpscQueue`, versus 68.9 million and 73.1 million respectively for `put_many([payload] * batch_size)` in the same count-only reusable receive path.
- `local-general-repeated-list-detect-64b-200m.json`: focused 200 million-message follow-up after adding exact repeated-list/tuple detection to variable-length `Queue.put_many()` and `SpscQueue.put_many()`; repeated-list `put_many([payload] * batch_size)` averaged 136.9 million messages/s for `Queue` and 177.7 million messages/s for `SpscQueue`, up from 68.9 million and 73.1 million in `local-general-repeated-api-64b-200m.json`.
- `local-spsc-variable-cursor-64b-200m.json`: focused 200 million-message `SpscQueue` confirmation after moving variable/repeated producer and reusable receive batch paths to cached SPSC cursor availability; 64-byte payloads at capacity 8192 with 4096-record batches averaged 240.5 million messages/s for repeated-list `put_many()` plus count-only reusable receives, 397.7 million for explicit `put_many_repeated()` plus count-only reusable receives, and 387.8 million for packed `put_many_from()` plus count-only reusable receives.
- `local-spsc-lengths-receive-64b-200m.json`: focused 200 million-message `SpscQueue` current-vs-`73b5b65` comparison after batching `get_many_into()` payload and length copies in Rust; repeated-list `put_many()` plus `get_many_into()` improved from 43.3 million to 188.7 million messages/s mean, while the count-only receive path stayed around 234-236 million messages/s.
- `local-queue-lengths-receive-64b-200m.json`: focused 200 million-message `Queue` current-vs-`12dd457` comparison after batching `get_many_into()` payload and length copies in Rust; repeated-list `put_many()` plus `get_many_into()` improved from 43.3 million to 160.2 million messages/s mean.
- `local-spsc-length-buffer-receive-64b-200m.json`: focused 200 million-message `SpscQueue` current-vs-`f0981f5` comparison for the caller-provided `uint64` length-buffer receive path; repeated-list `put_many()` plus `get_many_into_lengths()` averaged 224.4 million messages/s versus 185.9 million for the incumbent list-return `get_many_into()` path.
- `local-fixed-repeated-api-spsc-64b-500m.json`: focused 500 million-message `FixedSpscQueue` comparison of repeated 64-byte records; explicit `put_many_repeated(data, count)` averaged 1.132 billion messages/s at capacity 16384 with 8192-record batches, versus 118.2 million for `put_many([payload] * batch_size)` in the same count-only reusable receive path.
- `local-fixed-repeated-api-queue-64b-200m.json`: focused 200 million-message `FixedQueue` comparison of repeated 64-byte records at capacity 8192 with 4096-record batches; explicit `put_many_repeated(data, count)` averaged 261.4 million messages/s versus 82.8 million for `put_many([payload] * batch_size)` in the same count-only reusable receive path.
- `local-fixed-queue-tuned-64b-100m.json`: focused 100 million-message `FixedQueue` fixed-record reusable-buffer tuning run showing capacity 8192 and 4096-record batches as the best confirmed local setting for 64-byte records.
- `local-fixed-spsc-sweep-64b.json`: 50 million-message `FixedSpscQueue` sweep over selected capacities and batch sizes for 64-byte fixed records.
- `local-fixed-spsc-tuned-64b-200m.json`: focused 200 million-message comparison at the fastest observed local fixed-record setting, capacity 8192 and 4096-record batches, for `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-spsc-cursor-packed-64b-100m.json`: focused 100 million-message `SpscQueue` confirmation after moving fixed-size packed producer and unchecked consumer claims to cached SPSC cursor availability; 64-byte records, capacity 8192, and 4096-record batches averaged 516.0 million messages/s locally versus the older same-setting `SpscQueue` reference at 216.1 million.
- `local-fixed-spsc-tuned-64b-2b.json`: focused 2 billion-message `FixedSpscQueue` confirmation comparing the incumbent capacity 8192 / 4096-record batches against capacity 16384 / 8192-record batches; the expanded setting averaged 1.109 billion messages/s locally.
- `local-fixed-spsc-bytes-send-64b-2b.json`: focused 2 billion-message `FixedSpscQueue` comparison at capacity 16384 with 8192-record batches; the immutable-bytes fixed producer path averaged 1.117 billion messages/s locally versus 1.072 billion for the generic fixed-size producer mode in the same run.
- `local-fixed-spsc-streaming-claim-64b-2b.json`: focused 2 billion-message current-vs-`45db958` comparison after splitting blocking fixed SPSC producer claims that would otherwise fill the whole ring; full-capacity 16384-record batches improved from 0.499 billion to 1.050 billion messages/s mean locally.
