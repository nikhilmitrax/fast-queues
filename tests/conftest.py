"""Shared pytest configuration, Hypothesis profiles, and queue test fixtures."""

from __future__ import annotations

from collections.abc import Callable, Iterator
import ctypes
import ctypes.util
import gc
import os
from pathlib import Path
from typing import Any

from hypothesis import settings
import pytest

from fast_multiprocessing import (
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SpscQueue,
)

settings.register_profile("fast", max_examples=20)
settings.register_profile("ci", max_examples=100, deadline=None)
settings.register_profile("deep", max_examples=1000, deadline=None)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "fast"))

INLINE_MAX_BYTES = 65_536
INLINE_BOUNDARY_SIZE = 65_536
DETACHED_BOUNDARY_SIZE = 65_537

VARIABLE_QUEUE_CLASSES: tuple[type[Queue] | type[SpscQueue], ...] = (Queue, SpscQueue)
FIXED_QUEUE_CLASSES: tuple[type[FixedQueue] | type[FixedSpscQueue], ...] = (
    FixedQueue,
    FixedSpscQueue,
)
MPMC_QUEUE_CLASSES: tuple[type[Queue] | type[FixedQueue], ...] = (Queue, FixedQueue)
SPSC_QUEUE_CLASSES: tuple[type[SpscQueue] | type[FixedSpscQueue], ...] = (
    SpscQueue,
    FixedSpscQueue,
)
NATIVE_QUEUE_CLASSES: tuple[type[Any], ...] = (
    Queue,
    SpscQueue,
    FixedQueue,
    FixedSpscQueue,
)
ALL_QUEUE_CLASSES: tuple[type[Any], ...] = (
    Queue,
    SpscQueue,
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
)

PYTEST_MARKERS = (
    "slow: marks slow tests (e.g., long-running or exhaustive property tests)",
    "stress: marks concurrency and high-volume stress tests",
    "process: marks multi-process tests using spawn/forkserver",
    "fork: marks POSIX os.fork() tests",
    "signal: marks OS signal (SIGINT) handling tests",
    "packaging: marks wheel, sdist, and release-artifact checks",
)


def pytest_configure(config: pytest.Config) -> None:
    """Register custom markers even if pytest runs without pyproject discovery."""
    for marker in PYTEST_MARKERS:
        config.addinivalue_line("markers", marker)


def _load_shm_unlink() -> Callable[[bytes], int] | None:
    candidates: list[str | None] = [None]
    rt_lib = ctypes.util.find_library("rt")
    if rt_lib:
        candidates.append(rt_lib)
    for lib_name in candidates:
        try:
            lib = ctypes.CDLL(lib_name, use_errno=True)
            func = getattr(lib, "shm_unlink", None)
            if func is not None:
                func.argtypes = [ctypes.c_char_p]
                func.restype = ctypes.c_int
                return func
        except OSError:
            continue
    return None


_SHM_UNLINK = _load_shm_unlink()
_DEV_SHM = Path("/dev/shm")


def unlink_shm_name(name: str) -> None:
    """Best-effort unlink of a POSIX shared-memory segment name."""
    if not name:
        return
    posix_name = name if name.startswith("/") else f"/{name}"
    if _SHM_UNLINK is not None:
        try:
            _SHM_UNLINK(posix_name.encode("utf-8"))
        except OSError:
            pass
    if _DEV_SHM.is_dir():
        try:
            (_DEV_SHM / posix_name.lstrip("/")).unlink(missing_ok=True)
        except OSError:
            pass


def shm_name_for(queue: Any) -> str | None:
    """Extract the underlying POSIX shared-memory name from a queue handle."""
    try:
        reduced = queue.__reduce__()
        args = reduced[1]
        if isinstance(queue, ObjectQueue):
            raw_queue = args[0]
            args = raw_queue.__reduce__()[1]
        name = args[0]
    except (AttributeError, IndexError, TypeError):
        return None
    return name if isinstance(name, str) and name.startswith("/") else None


def make_queue(
    cls: type[Any],
    capacity: int = 16,
    slot_size: int = 64,
    **kwargs: Any,
) -> Any:
    """Instantiate any native queue or ObjectQueue with a uniform (capacity, slot_size) API."""
    if cls in FIXED_QUEUE_CLASSES:
        record_size = kwargs.pop("record_size", slot_size)
        return cls(capacity=capacity, record_size=record_size, **kwargs)
    return cls(capacity=capacity, slot_size=slot_size, **kwargs)


def make_payload(size: int, *, tag: int = 0) -> bytes:
    """Generate a deterministic, non-uniform byte payload of exact length `size`."""
    if size < 0:
        raise ValueError("payload size must be non-negative")
    if size == 0:
        return b""
    seed_block = bytes(((tag + i * 31) & 0xFF) for i in range(min(size, 251)))
    repeats, rem = divmod(size, len(seed_block))
    return seed_block * repeats + seed_block[:rem]


def make_inline_payload(size: int = INLINE_BOUNDARY_SIZE, *, tag: int = 0) -> bytes:
    """Generate a payload up to 64 KiB (optimistic inline Rust fast path)."""
    if not 0 <= size <= INLINE_MAX_BYTES:
        raise ValueError(f"inline payload size must be in 0..={INLINE_MAX_BYTES}")
    return make_payload(size, tag=tag)


def make_detached_payload(size: int = DETACHED_BOUNDARY_SIZE, *, tag: int = 0) -> bytes:
    """Generate a payload > 64 KiB (GIL-detached copy / wait path)."""
    if size <= INLINE_MAX_BYTES:
        raise ValueError(f"detached payload size must exceed {INLINE_MAX_BYTES}")
    return make_payload(size, tag=tag)


class ShmCleanupRegistry:
    """Tracks queues and POSIX shared-memory names created during a test."""

    def __init__(self) -> None:
        self._queues: list[Any] = []
        self._names: set[str] = set()

    def track(self, target: Any) -> Any:
        if isinstance(target, str):
            self._names.add(target)
            return target
        name = shm_name_for(target)
        if name is not None:
            self._names.add(name)
        self._queues.append(target)
        return target

    def cleanup(self) -> None:
        for q in reversed(self._queues):
            try:
                q.close()
            except Exception:
                pass
        self._queues.clear()
        gc.collect()
        for name in sorted(self._names):
            unlink_shm_name(name)
        self._names.clear()


@pytest.fixture
def shm_cleanup() -> Iterator[ShmCleanupRegistry]:
    """Provide an explicit shared-memory tracker that closes and unlinks on teardown."""
    registry = ShmCleanupRegistry()
    try:
        yield registry
    finally:
        registry.cleanup()


@pytest.fixture(autouse=True)
def cleanup_own_shm() -> Iterator[None]:
    """On Linux (/dev/shm), unlink any new fmp segments owned by this PID after gc."""
    if not _DEV_SHM.is_dir():
        yield
        return
    prefix = f"fmp_{os.getpid():x}_"
    before = {p.name for p in _DEV_SHM.iterdir() if p.name.startswith(prefix)}
    try:
        yield
    finally:
        gc.collect()
        try:
            after = {p.name for p in _DEV_SHM.iterdir() if p.name.startswith(prefix)}
        except OSError:
            after = set()
        for leaked in sorted(after - before):
            unlink_shm_name(f"/{leaked}")


@pytest.fixture(params=NATIVE_QUEUE_CLASSES, ids=lambda cls: cls.__name__)
def native_queue_cls(request: pytest.FixtureRequest) -> type[Any]:
    return request.param


@pytest.fixture(params=VARIABLE_QUEUE_CLASSES, ids=lambda cls: cls.__name__)
def variable_queue_cls(request: pytest.FixtureRequest) -> type[Queue] | type[SpscQueue]:
    return request.param


@pytest.fixture(params=FIXED_QUEUE_CLASSES, ids=lambda cls: cls.__name__)
def fixed_queue_cls(
    request: pytest.FixtureRequest,
) -> type[FixedQueue] | type[FixedSpscQueue]:
    return request.param


@pytest.fixture(params=SPSC_QUEUE_CLASSES, ids=lambda cls: cls.__name__)
def spsc_queue_cls(
    request: pytest.FixtureRequest,
) -> type[SpscQueue] | type[FixedSpscQueue]:
    return request.param


@pytest.fixture(params=MPMC_QUEUE_CLASSES, ids=lambda cls: cls.__name__)
def mpmc_queue_cls(request: pytest.FixtureRequest) -> type[Queue] | type[FixedQueue]:
    return request.param


@pytest.fixture(params=(False, True), ids=("object_mpmc", "object_spsc"))
def object_queue_spsc(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


@pytest.fixture
def queue_factory(shm_cleanup: ShmCleanupRegistry) -> Callable[..., Any]:
    """Create queues that are automatically closed and unlinked after the test."""

    def _create(
        cls: type[Any],
        capacity: int = 16,
        slot_size: int = 64,
        **kwargs: Any,
    ) -> Any:
        q = make_queue(cls, capacity=capacity, slot_size=slot_size, **kwargs)
        return shm_cleanup.track(q)

    return _create


@pytest.fixture
def native_queue(
    native_queue_cls: type[Any],
    queue_factory: Callable[..., Any],
) -> Any:
    """A small parameterized instance of each of the 4 native queue classes."""
    return queue_factory(native_queue_cls, capacity=16, slot_size=64)


@pytest.fixture
def object_queue(
    object_queue_spsc: bool,
    queue_factory: Callable[..., Any],
) -> ObjectQueue:
    """A parameterized ObjectQueue instance for both MPMC and SPSC modes."""
    return queue_factory(ObjectQueue, capacity=16, slot_size=4096, spsc=object_queue_spsc)


@pytest.fixture(
    params=(INLINE_BOUNDARY_SIZE, DETACHED_BOUNDARY_SIZE),
    ids=("inline_64kib", "detached_64kib_plus_1"),
)
def payload_boundary_size(request: pytest.FixtureRequest) -> int:
    return int(request.param)


@pytest.fixture
def payload_bytes(payload_boundary_size: int) -> bytes:
    """Deterministic payload bytes exercising the 64 KiB inline/detached boundary."""
    return make_payload(payload_boundary_size)
