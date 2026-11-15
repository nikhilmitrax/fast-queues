"""Run the release benchmark matrix and store raw JSON under benchmarks/results/.

Usage: python benchmarks/run_release_matrix.py [REPEATS] [workload,workload,...]

Each workload runs REPEATS times (default 5); each output file includes both all
raw runs and a per-entry `summary` (median, IQR, min, max, mean).
"""

from __future__ import annotations

import json
import platform
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from benchmarks._common import detect_cpu_brand, detect_os_kernel, summarize_series  # noqa: E402

ROOT = _REPO_ROOT
OUT = ROOT / "benchmarks" / "results"
PY = sys.executable
VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]["version"]

WORKLOADS: dict[str, list[str]] = {
    "queues-spsc-64b": [
        "bench_queues.py",
        "--topology",
        "spsc",
        "--payload-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "4096",
        "--slot-size",
        "64",
    ],
    "queues-mpsc-64b": [
        "bench_queues.py",
        "--topology",
        "mpsc",
        "--payload-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "4096",
        "--slot-size",
        "64",
    ],
    "queues-mpmc-64b": [
        "bench_queues.py",
        "--topology",
        "mpmc",
        "--payload-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "4096",
        "--slot-size",
        "64",
    ],
    "queues-spsc-64k": [
        "bench_queues.py",
        "--topology",
        "spsc",
        "--payload-size",
        "65536",
        "--min-duration",
        "1.0",
        "--capacity",
        "256",
        "--slot-size",
        "65536",
    ],
    "queues-dict-spsc": [
        "bench_queues.py",
        "--topology",
        "spsc",
        "--payload-kind",
        "dict",
        "--payload-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "4096",
        "--slot-size",
        "512",
    ],
    "queues-dict-mpsc": [
        "bench_queues.py",
        "--topology",
        "mpsc",
        "--payload-kind",
        "dict",
        "--payload-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "4096",
        "--slot-size",
        "512",
    ],
    "queues-oob-1m": [
        "bench_queues.py",
        "--topology",
        "spsc",
        "--payload-kind",
        "oob",
        "--payload-size",
        "1048576",
        "--min-duration",
        "1.0",
        "--capacity",
        "32",
        "--slot-size",
        "1052672",
    ],
    "payload-sweep-spsc": [
        "bench_payload_sweep.py",
        "--payload-sizes",
        "64,1024,65536,1048576",
        "--min-duration",
        "0.5",
    ],
    "batch-fixed-spsc-packed": [
        "bench_batch.py",
        "--queue",
        "fixed-spsc",
        "--mode",
        "packed",
        "--payload-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "16384",
        "--batch-size",
        "8192",
    ],
    "batch-spsc-packed": [
        "bench_batch.py",
        "--queue",
        "spsc",
        "--mode",
        "packed",
        "--payload-size",
        "64",
        "--slot-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "16384",
        "--batch-size",
        "8192",
    ],
    "batch-queue-mpsc-packed": [
        "bench_batch.py",
        "--queue",
        "queue",
        "--topology",
        "mpsc",
        "--mode",
        "packed",
        "--payload-size",
        "64",
        "--slot-size",
        "64",
        "--min-duration",
        "1.0",
        "--capacity",
        "8192",
        "--batch-size",
        "4096",
    ],
    "get-into-64k": [
        "bench_get_into.py",
        "--min-duration",
        "0.5",
        "--payload-size",
        "65536",
        "--capacity",
        "256",
        "--slot-size",
        "65536",
    ],
    "put-from-64k": [
        "bench_put_from.py",
        "--min-duration",
        "0.5",
        "--payload-size",
        "65536",
        "--capacity",
        "256",
        "--slot-size",
        "65536",
    ],
    "idle-cpu": [
        "bench_idle_cpu.py",
        "--duration",
        "3.0",
        "--timeout",
        "0.5",
    ],
}

_IDENTITY_FIELDS = (
    "queue",
    "mode",
    "receive_mode",
    "send_mode",
    "topology",
    "payload_kind",
    "payload_size",
    "batch_size",
    "capacity",
    "slot_size",
)

_METRIC_FIELDS = (
    "messages_per_second",
    "ns_per_message",
    "mib_per_second",
    "gib_per_second",
    "roundtrip_p50_us",
    "roundtrip_p99_us",
    "roundtrip_p999_us",
    "parked_rtt_p50_us",
    "parked_rtt_p99_us",
    "parked_rtt_p999_us",
    "cpu_percent_of_one_core",
    "seconds",
    "messages",
    "warmup_messages",
)


def summarize_runs(runs: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Aggregate repeated benchmark runs by entry identity into median/IQR/min/max/mean."""
    grouped: dict[tuple[tuple[str, Any], ...], list[dict[str, Any]]] = {}
    order: list[tuple[tuple[str, Any], ...]] = []
    for run in runs:
        for rec in run:
            key = tuple((field, rec[field]) for field in _IDENTITY_FIELDS if field in rec)
            if key not in grouped:
                grouped[key] = []
                order.append(key)
            grouped[key].append(rec)

    summary: list[dict[str, Any]] = []
    for key in order:
        group = grouped[key]
        entry: dict[str, Any] = dict(key)
        entry["repeats"] = len(group)
        metrics: dict[str, dict[str, float]] = {}
        for metric in _METRIC_FIELDS:
            if metric in group[0] and isinstance(group[0][metric], (int, float)):
                metrics[metric] = summarize_series([float(r[metric]) for r in group])
        entry["metrics"] = metrics
        summary.append(entry)
    return summary


def main() -> None:
    repeats = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    only = set(sys.argv[2].split(",")) if len(sys.argv) > 2 else None
    if repeats <= 0:
        raise ValueError("REPEATS must be positive")
    if only:
        unknown = sorted(only - set(WORKLOADS))
        if unknown:
            raise ValueError(f"unknown workloads: {unknown}")

    cpu_brand = detect_cpu_brand()
    os_kernel = detect_os_kernel()

    for name, args in WORKLOADS.items():
        if only and name not in only:
            continue
        cmd = [PY, str(ROOT / "benchmarks" / args[0]), *args[1:], "--json-only"]
        runs: list[list[dict[str, Any]]] = []
        for rep in range(repeats):
            t0 = time.perf_counter()
            proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=1800)
            if proc.returncode != 0:
                print(f"{name} run {rep} FAILED:\n{proc.stderr[-2000:]}", flush=True)
                sys.exit(1)
            runs.append(json.loads(proc.stdout))
            print(f"{name} run {rep + 1}/{repeats} done in {time.perf_counter() - t0:.1f}s", flush=True)
        doc = {
            "command": "python benchmarks/" + " ".join(args),
            "repeats": repeats,
            "cpu_brand": cpu_brand,
            "os_kernel": os_kernel,
            "machine": platform.machine(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "summary": summarize_runs(runs),
            "runs": runs,
        }
        OUT.mkdir(parents=True, exist_ok=True)
        (OUT / f"release-{VERSION}-{name}.json").write_text(
            json.dumps(doc, indent=2, sort_keys=True) + "\n"
        )


if __name__ == "__main__":
    main()
