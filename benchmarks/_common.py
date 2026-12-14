"""Shared benchmark infrastructure: timing barriers, calibration, stats, and payloads."""

from __future__ import annotations

import math
import os
import pickle
import platform
import statistics
import subprocess
import sys
import warnings
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, TypeVar

T = TypeVar("T")

_REPO_ROOT = str(Path(__file__).resolve().parents[1])


def ensure_repo_root_on_path() -> None:
    """Ensure the repository root is on sys.path so benchmarks._common imports consistently."""
    if _REPO_ROOT not in sys.path:
        sys.path.insert(0, _REPO_ROOT)


def detect_cpu_brand() -> str:
    """Return a human-readable CPU model/brand string."""
    if sys.platform == "darwin":
        try:
            proc = subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                timeout=2,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return proc.stdout.strip()
        except Exception:
            pass
    elif sys.platform.startswith("linux"):
        try:
            for line in Path("/proc/cpuinfo").read_text().splitlines():
                if line.startswith("model name"):
                    _, _, value = line.partition(":")
                    if value.strip():
                        return value.strip()
        except Exception:
            pass
    return platform.processor() or platform.machine()


def detect_os_kernel() -> str:
    """Return OS name and kernel release."""
    return f"{platform.system()} {platform.release()}"


def load_torch_info(start_method: str = "spawn") -> tuple[Any, str | None]:
    """Return (torch.multiprocessing.Queue, torch.__version__) when PyTorch is installed."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            import torch  # type: ignore
            import torch.multiprocessing as torch_mp  # type: ignore
    except Exception:
        return None, None
    return torch_mp.get_context(start_method).Queue, torch.__version__


def parse_pin_cpus(spec: str | None) -> list[int] | None:
    """Parse --pin-cpus specification into an ordered list of CPU IDs on Linux."""
    if spec is None:
        return None
    if not hasattr(os, "sched_setaffinity") or not hasattr(os, "sched_getaffinity"):
        raise ValueError("CPU affinity pinning (--pin-cpus) requires os.sched_setaffinity (Linux only)")

    allowed = sorted(os.sched_getaffinity(0))
    if not allowed:
        raise ValueError("no CPUs reported by os.sched_getaffinity(0)")

    cleaned = spec.strip()
    if not cleaned:
        raise ValueError("--pin-cpus specification must not be empty")

    if cleaned.lower() == "auto":
        allowed_set = set(allowed)
        seen_sibling_groups: set[tuple[int, ...]] = set()
        primaries: list[int] = []
        secondaries: list[int] = []
        for cpu in allowed:
            topo_path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
            if topo_path.exists():
                try:
                    siblings = tuple(
                        sorted(
                            c
                            for part in topo_path.read_text().strip().split(",")
                            for c in (
                                range(int(part.split("-")[0]), int(part.split("-")[1]) + 1)
                                if "-" in part
                                else [int(part)]
                            )
                            if c in allowed_set
                        )
                    )
                    if siblings and siblings not in seen_sibling_groups:
                        seen_sibling_groups.add(siblings)
                        primaries.append(siblings[0])
                        secondaries.extend(siblings[1:])
                        continue
                    if siblings:
                        continue
                except Exception:
                    pass
            primaries.append(cpu)
        return primaries + secondaries

    cpus: list[int] = []
    allowed_set = set(allowed)
    for part in cleaned.split(","):
        token = part.strip()
        if not token:
            continue
        try:
            cpu = int(token)
        except ValueError as exc:
            raise ValueError(f"invalid CPU ID {token!r} in --pin-cpus") from exc
        if cpu < 0:
            raise ValueError(f"CPU ID must be non-negative, got {cpu}")
        if cpu not in allowed_set:
            raise ValueError(f"CPU {cpu} is not in allowed affinity mask {allowed}")
        cpus.append(cpu)
    if not cpus:
        raise ValueError("--pin-cpus must specify at least one CPU ID")
    return cpus


def apply_worker_affinity(pinned_cpus: Sequence[int] | None, worker_slot: int) -> None:
    """Pin the current process to the CPU assigned to worker_slot when pinning is enabled."""
    if pinned_cpus:
        cpu = pinned_cpus[worker_slot % len(pinned_cpus)]
        os.sched_setaffinity(0, {cpu})


class OobPayload:
    """PEP 574 protocol-5 out-of-band buffer carrier (stdlib stand-in for numpy.ndarray)."""

    __slots__ = ("meta", "buf")

    def __init__(self, meta: dict[str, object], buf: bytearray | bytes | memoryview) -> None:
        self.meta = meta
        self.buf = buf

    @classmethod
    def _rebuild(cls, meta: dict[str, object], buf: object) -> OobPayload:
        return cls(meta, buf)  # type: ignore[arg-type]

    def __reduce_ex__(self, protocol: int) -> tuple[Any, tuple[Any, ...]]:
        if protocol >= 5:
            return (self._rebuild, (self.meta, pickle.PickleBuffer(self.buf)))
        return (self._rebuild, (self.meta, bytes(self.buf)))


def percentile_sorted(sorted_values: Sequence[float], q: float) -> float:
    """Compute linearly interpolated percentile (0.0 <= q <= 1.0) on a sorted non-empty sequence."""
    n = len(sorted_values)
    if n == 0:
        raise ValueError("cannot compute percentile of empty sequence")
    if not 0.0 <= q <= 1.0:
        raise ValueError(f"quantile q must be in [0.0, 1.0], got {q}")
    if n == 1:
        return float(sorted_values[0])
    pos = q * (n - 1)
    lo = int(pos)
    hi = min(lo + 1, n - 1)
    frac = pos - lo
    return float(sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * frac)


def compute_latency_percentiles(samples_us: Sequence[float]) -> tuple[float, float, float]:
    """Return (p50, p99, p99.9) in microseconds from raw latency samples."""
    ordered = sorted(float(v) for v in samples_us)
    return (
        percentile_sorted(ordered, 0.50),
        percentile_sorted(ordered, 0.99),
        percentile_sorted(ordered, 0.999),
    )


def summarize_series(values: Sequence[float]) -> dict[str, float]:
    """Return median, IQR, q25, q75, min, max, and mean for a non-empty numeric series."""
    ordered = sorted(float(v) for v in values)
    q25 = percentile_sorted(ordered, 0.25)
    q75 = percentile_sorted(ordered, 0.75)
    return {
        "median": percentile_sorted(ordered, 0.50),
        "iqr": q75 - q25,
        "q25": q25,
        "q75": q75,
        "min": ordered[0],
        "max": ordered[-1],
        "mean": statistics.fmean(ordered),
    }


def round_quantum(n: int, quantum: int) -> int:
    """Round n up to a positive multiple of quantum."""
    if quantum <= 0:
        raise ValueError("quantum must be greater than 0")
    return max(quantum, ((n + quantum - 1) // quantum) * quantum)


def default_warmup_messages(
    messages: int,
    capacity: int,
    quantum: int,
    explicit_warmup: int | None,
) -> int:
    """Compute a warmup message count that is a multiple of quantum (or 0 if explicitly 0)."""
    if explicit_warmup is not None:
        if explicit_warmup < 0:
            raise ValueError("warmup_messages must be non-negative")
        if explicit_warmup == 0:
            return 0
        return round_quantum(explicit_warmup, quantum)

    if messages <= 0:
        raise ValueError("messages must be greater than 0")
    raw_target = min(max(capacity * 2, 64), max(quantum, messages // 4), 16_384)
    return max(quantum, (raw_target // quantum) * quantum)


def resolve_duration_and_messages(
    explicit_messages: int | None,
    explicit_min_duration: float | None,
    *,
    default_min_duration: float = 1.0,
) -> tuple[int | None, float]:
    """Resolve (explicit_messages, min_duration) preserving exact --messages when no --min-duration."""
    if explicit_messages is not None and explicit_messages <= 0:
        raise ValueError("messages must be greater than 0")
    if explicit_min_duration is not None and explicit_min_duration < 0.0:
        raise ValueError("min_duration must be non-negative")

    if explicit_min_duration is not None:
        return explicit_messages, explicit_min_duration
    if explicit_messages is not None:
        return explicit_messages, 0.0
    return None, default_min_duration


def run_timed_workers(processes: Sequence[Any], timing_q: Any) -> float:
    """Start workers, join and verify exit codes, and compute steady-state wall seconds."""
    for proc in processes:
        proc.start()
    for idx, proc in enumerate(processes):
        proc.join()
        if proc.exitcode != 0:
            raise RuntimeError(f"worker {idx} exited with {proc.exitcode}")

    pairs: list[tuple[int, int]] = []
    for _ in range(len(processes)):
        pairs.append(timing_q.get())

    close = getattr(timing_q, "close", None)
    if close is not None:
        close()

    min_t0 = min(t0 for t0, _ in pairs)
    max_t1 = max(t1 for _, t1 in pairs)
    return max((max_t1 - min_t0) / 1e9, 1e-9)


def _extract_seconds(result: Any) -> float:
    if hasattr(result, "seconds"):
        return float(result.seconds)
    if isinstance(result, dict) and "seconds" in result:
        return float(result["seconds"])
    return float(result)


def calibrate_and_run(
    run_once_fn: Callable[[int], T],
    *,
    explicit_messages: int | None,
    min_duration: float,
    quantum: int,
    payload_size: int,
    default_probe_cap: int = 16_384,
) -> tuple[int, T]:
    """Run run_once_fn(count), scaling message count until steady-state seconds >= min_duration."""
    if explicit_messages is not None and min_duration <= 0.0:
        return explicit_messages, run_once_fn(explicit_messages)

    if explicit_messages is not None:
        count = round_quantum(explicit_messages, quantum)
    else:
        effective_size = max(payload_size, 1)
        min_floor = max(64, quantum * 4)
        if effective_size >= 262_144:
            raw = max(128, (16 * 1024 * 1024) // effective_size)
        elif effective_size >= 16_384:
            raw = max(1_024, (16 * 1024 * 1024) // effective_size)
        else:
            raw = default_probe_cap
        count = round_quantum(max(raw, min_floor), quantum)

    result = run_once_fn(count)
    if min_duration <= 0.0:
        return count, result

    for _ in range(8):
        seconds = _extract_seconds(result)
        if seconds >= min_duration:
            return count, result
        if seconds < 0.02:
            next_count = count * 10
        else:
            scale = max((min_duration * 1.15) / seconds, 1.25)
            next_count = int(math.ceil(count * scale))
        count = round_quantum(max(next_count, count + quantum), quantum)
        result = run_once_fn(count)

    return count, result


def validate_topology_counts(topology: str) -> tuple[int, int]:
    """Return (producers, consumers) for spsc, mpsc, or mpmc."""
    if topology == "spsc":
        return 1, 1
    if topology == "mpsc":
        return 4, 1
    if topology == "mpmc":
        return 4, 4
    raise ValueError(f"unknown topology {topology}")

