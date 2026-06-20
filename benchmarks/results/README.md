# Benchmark Results

This directory stores local benchmark outputs used to guide optimization.

Queue-comparison JSON files record queue name, topology, payload size, message count, process counts, capacity, slot size, throughput, MiB/s, p50 latency, p99 latency, Python version, platform, machine architecture, process start method, the installed `fast_multiprocessing` native build profile, whether Torch was available, and the Torch version when present. Mode-specific JSON files also record `receive_mode`, `send_mode`, or `mode` for focused API comparisons.

Throughput timing uses a ready/start gate. Worker processes are spawned first, each worker reports that it has reached the benchmark entry point, and then the parent starts the timer and releases the workers together. This keeps process startup out of the timed queue-throughput window.

Saturated residence latency is measured in a separate pass from throughput. Producers send payloads whose first eight bytes contain `time.perf_counter_ns()` at enqueue time; consumers compute elapsed time at dequeue and the harness records p50 and p99 in microseconds.

Round-trip latency is measured with a ping-pong worker and two queue instances. The parent records elapsed time for `request.put(payload)` followed by `response.get()`, while a spawned child echoes each request payload into the response queue.

Recorded local runs:

- `local-baseline.json`: 10,000-message SPSC baseline with 64-byte payloads, including `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-spsc-64b.json`: 100,000-message SPSC topology run with 64-byte payloads, including `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-spsc-packed-threshold-64b-50m.json`: focused 50 million-message current-vs-`9b4e921` comparison for `SpscQueue` packed fixed-size reusable-buffer mode, covering the guarded 256-record path and 4096-record packed-copy path.
- `local-mpsc-64b.json`: 20,000-message MPSC topology run with 64-byte payloads.
- `local-mpmc-64b.json`: 20,000-message MPMC topology run with 64-byte payloads.
- `local-spsc-payload-sweep.json`: SPSC sweep covering 8 B, 64 B, 1 KiB, 4 KiB, and 64 KiB payloads.
- `local-get-into-64k.json`: SPSC comparison of normal `get()` versus reusable-buffer `get_into(bytearray)` and `get_into(memoryview(bytearray))` for 64 KiB payloads.
- `local-put-from-64k.json`: SPSC comparison of prebuilt `bytes`, `put(bytes(bytearray))`, and reusable-buffer `put_from(bytearray)` producer paths for 64 KiB payloads.
- `local-batch-64b.json`: SPSC comparison of single-message `put()`/`get()`, batched `put_many()`/`get_many()`, packed fixed-size `put_many_from()` producer batches, slot-strided reusable-buffer receives, packed reusable-buffer receives, and unchecked fixed-record receives for 64-byte payloads, including `Queue`, `SpscQueue`, and `FixedSpscQueue`; fixed-record modes use the payload-sized default slot size.
- `local-packed-batch-64b-5m.json`: focused 5 million-message SPSC comparison of packed fixed-size `put_many_from()` with slot-strided `get_many_into_count()`, packed `get_many_into_packed_count()`, and unchecked fixed-record `get_many_fixed_into_count_unchecked()` receive paths for `Queue`, `SpscQueue`, and `FixedSpscQueue`, using fixed 64-byte slots.
- `local-fixed-slot-batch-64b-10m.json`: focused 10 million-message SPSC run of packed fixed-size `put_many_from()` with unchecked fixed-record receives, 64-byte slots, and 256-record batches for `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-queue-mpsc-claim-limit-64b-100m.json`: focused 100 million-message `Queue` 4-producer/1-consumer comparison for packed 64-byte payloads at capacity 8192 with 4096-record caller batches; `producer_claim_limit=32` averaged 100.5 million messages/s versus 25.8 million for the default unlimited producer claim.
- `local-fixed-queue-batch-64b-10m.json`: focused 10 million-message fixed-record MPMC comparison of `Queue` and `FixedQueue`, 64-byte records, and 256-record batches.
- `local-fixed-queue-single-64b-300k.json`: focused 300,000-message current-vs-`4fa799e` comparison of single-record `FixedQueue` SPSC and MPSC throughput with 64-byte records and capacity 1024, after specializing fixed single put/get paths.
- `local-fixed-queue-mpsc-batch-tuning-64b-100m.json`: focused 100 million-message `FixedQueue` 4-producer/1-consumer tuning run for packed 64-byte fixed records at capacity 8192; 64-record producer batches averaged 90.9 million messages/s versus 26.1 million for 4096-record producer batches.
- `local-fixed-queue-mpsc-claim-limit-64b-100m.json`: focused 100 million-message `FixedQueue` 4-producer/1-consumer comparison for packed 64-byte fixed records at capacity 8192 with 4096-record caller batches; `producer_claim_limit=32` averaged 97.0 million messages/s versus 24.4 million for the default unlimited producer claim.
- `local-fixed-repeated-batch-64b-50m.json`: focused 50 million-message current-vs-`de25535` comparison for repeated fixed-record `put_many([payload] * batch_size)` workloads; `FixedSpscQueue` reusable-buffer receives improved from 94.1 million to 104.6 million messages/s locally.
- `local-fixed-single-owner-repeated-batch-64b-50m.json`: focused 50 million-message current-vs-`964ef76` comparison after keeping a single Python owner for all-repeated fixed-record `put_many([payload] * batch_size)` batches; `FixedSpscQueue` count-only reusable-buffer receives improved from 105.0 million to 117.1 million messages/s mean locally.
- `local-general-repeated-api-64b-200m.json`: focused 200 million-message `Queue` and `SpscQueue` comparison of repeated 64-byte payloads at capacity 8192 with 4096-record batches; explicit `put_many_repeated(data, count)` averaged 141.5 million messages/s for `Queue` and 105.3 million messages/s for `SpscQueue`, versus 68.9 million and 73.1 million respectively for `put_many([payload] * batch_size)` in the same count-only reusable receive path.
- `local-fixed-repeated-api-spsc-64b-500m.json`: focused 500 million-message `FixedSpscQueue` comparison of repeated 64-byte records; explicit `put_many_repeated(data, count)` averaged 1.132 billion messages/s at capacity 16384 with 8192-record batches, versus 118.2 million for `put_many([payload] * batch_size)` in the same count-only reusable receive path.
- `local-fixed-repeated-api-queue-64b-200m.json`: focused 200 million-message `FixedQueue` comparison of repeated 64-byte records at capacity 8192 with 4096-record batches; explicit `put_many_repeated(data, count)` averaged 261.4 million messages/s versus 82.8 million for `put_many([payload] * batch_size)` in the same count-only reusable receive path.
- `local-fixed-queue-tuned-64b-100m.json`: focused 100 million-message `FixedQueue` fixed-record reusable-buffer tuning run showing capacity 8192 and 4096-record batches as the best confirmed local setting for 64-byte records.
- `local-fixed-spsc-sweep-64b.json`: 50 million-message `FixedSpscQueue` sweep over selected capacities and batch sizes for 64-byte fixed records.
- `local-fixed-spsc-tuned-64b-200m.json`: focused 200 million-message comparison at the fastest observed local fixed-record setting, capacity 8192 and 4096-record batches, for `Queue`, `SpscQueue`, and `FixedSpscQueue`.
- `local-fixed-spsc-tuned-64b-2b.json`: focused 2 billion-message `FixedSpscQueue` confirmation comparing the incumbent capacity 8192 / 4096-record batches against capacity 16384 / 8192-record batches; the expanded setting averaged 1.109 billion messages/s locally.
- `local-fixed-spsc-bytes-send-64b-2b.json`: focused 2 billion-message `FixedSpscQueue` comparison at capacity 16384 with 8192-record batches; the immutable-bytes fixed producer path averaged 1.117 billion messages/s locally versus 1.072 billion for the generic fixed-size producer mode in the same run.
- `local-fixed-spsc-streaming-claim-64b-2b.json`: focused 2 billion-message current-vs-`45db958` comparison after splitting blocking fixed SPSC producer claims that would otherwise fill the whole ring; full-capacity 16384-record batches improved from 0.499 billion to 1.050 billion messages/s mean locally.
