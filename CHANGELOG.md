# Changelog

## 0.1.0

Initial alpha release of the Rust-backed Python queue core.

- Variable-record `Queue` and fixed-record `FixedQueue` for multiple producers
  and consumers.
- Specialized `SpscQueue` and `FixedSpscQueue` for one producer and one consumer.
- Spawn-compatible shared-memory handles, blocking and nonblocking operations,
  timeouts, and standard `queue.Empty` / `queue.Full` exceptions.
- Packed and repeated batch producers, reusable receive buffers, native uint64
  length buffers, and automatic MPSC producer claim limits.
- Type stubs, usage documentation, runnable examples, and recorded benchmarks.
- Native CPython 3.11-3.14 wheels for macOS 11+ on Apple Silicon and a source
  distribution containing the tests and benchmark harness.

Payloads are raw bytes. This release does not provide object serialization,
process pools, Windows support, or recovery from a process dying while it owns
a ring claim. SPSC ownership is the caller's responsibility, and `close()` closes
the shared ring for all attached processes. See [the usage guide](docs/usage.md)
for lifecycle and batching contracts.
