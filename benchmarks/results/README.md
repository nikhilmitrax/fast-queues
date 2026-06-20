# Benchmark Results

This directory stores local benchmark outputs used to guide optimization.

Each JSON file records queue name, topology, payload size, message count, process counts, capacity, slot size, Python version, platform, machine architecture, process start method, whether Torch was available, and the Torch version when present.

Recorded local runs:

- `local-baseline.json`: 10,000-message SPSC baseline with 64-byte payloads.
- `local-spsc-64b.json`: 20,000-message SPSC topology run with 64-byte payloads.
- `local-mpsc-64b.json`: 20,000-message MPSC topology run with 64-byte payloads.
- `local-mpmc-64b.json`: 20,000-message MPMC topology run with 64-byte payloads.
