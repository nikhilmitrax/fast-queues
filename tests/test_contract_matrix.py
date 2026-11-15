"""Cross-queue single-process contract matrix for native and object queues."""

from __future__ import annotations

import array
from dataclasses import dataclass
import gc
import pickle
import queue as std_queue
import struct
import sys
import threading
import time
from typing import Any
from unittest.mock import patch

import pytest

from fast_multiprocessing import (
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SpscQueue,
)
from fast_multiprocessing._object_queue import _OOB_FRAME_TAG, _dump_parts, _loads_from_buffer, _pack_frame

INLINE_BOUNDARY = 65_536
DETACHED_BOUNDARY = 65_537
DETACHED_LARGE = 131_072

VARIABLE_QUEUES = (Queue, SpscQueue)
FIXED_QUEUES = (FixedQueue, FixedSpscQueue)
MPMC_QUEUES = (Queue, FixedQueue)
SPSC_QUEUES = (SpscQueue, FixedSpscQueue)
NATIVE_QUEUES = (Queue, SpscQueue, FixedQueue, FixedSpscQueue)

QUEUE_SPECS: tuple[tuple[type[Any], dict[str, Any]], ...] = (
    (Queue, {}),
    (SpscQueue, {}),
    (FixedQueue, {}),
    (FixedSpscQueue, {}),
    (ObjectQueue, {"spsc": False}),
    (ObjectQueue, {"spsc": True}),
)
QUEUE_SPEC_IDS = (
    "Queue",
    "SpscQueue",
    "FixedQueue",
    "FixedSpscQueue",
    "ObjectQueue_mpmc",
    "ObjectQueue_spsc",
)

ALL_BOUNDARY_SIZES = (0, 1, INLINE_BOUNDARY, DETACHED_BOUNDARY, DETACHED_LARGE)
NONZERO_BOUNDARY_SIZES = (1, INLINE_BOUNDARY, DETACHED_BOUNDARY, DETACHED_LARGE)


@dataclass
class SampleTask:
    task_id: int
    tags: list[str]
    score: float


class VersionedRecord:
    readable_version = 2

    def __getstate__(self) -> dict[str, int]:
        return {"version": 2}

    def __setstate__(self, state: dict[str, int]) -> None:
        if state["version"] > self.readable_version:
            raise ValueError("unsupported record version")


def _payload(size: int, *, tag: int = 0) -> bytes:
    """Return deterministic non-uniform bytes of exact length `size`."""
    if size == 0:
        return b""
    seed = bytes(((tag + i * 31) & 0xFF) for i in range(min(size, 251)))
    reps, rem = divmod(size, len(seed))
    return seed * reps + seed[:rem]


def _spawn_spec_queue(
    queue_factory: Any,
    spec: tuple[type[Any], dict[str, Any]],
    *,
    capacity: int,
    slot_size: int,
    **extra: Any,
) -> Any:
    cls, base_kwargs = spec
    kwargs = {**base_kwargs, **extra}
    return queue_factory(cls, capacity=capacity, slot_size=slot_size, **kwargs)


def _sample_item(cls: type[Any], size: int = 8, *, tag: int = 0) -> Any:
    if cls is ObjectQueue:
        return {"tag": tag, "data": _payload(size, tag=tag)}
    return _payload(size, tag=tag)


def _slot_size_for(cls: type[Any], payload_len: int) -> int:
    if cls is ObjectQueue:
        return max(payload_len + 1024, 1024)
    return max(payload_len, 1)


def _unpacked_bytes(item: Any) -> bytes:
    if isinstance(item, dict) and "pb" in item:
        return bytes(memoryview(item["pb"]))
    return item


# ---------------------------------------------------------------------------
# 1. Constructor validation, aliases, defaults, and lifecycle
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
def test_constructor_dimension_validation(spec: tuple[type[Any], dict[str, Any]]) -> None:
    cls, kwargs = spec
    with pytest.raises(ValueError, match="capacity must be greater than 0"):
        cls(0, 16, **kwargs)
    with pytest.raises(ValueError, match="power of two"):
        cls(3, 16, **kwargs)
    with pytest.raises(ValueError, match="greater than 0"):
        cls(4, 0, **kwargs)

    is_spsc = cls in SPSC_QUEUES or kwargs.get("spsc", False)
    if not is_spsc:
        with pytest.raises(ValueError, match="at least 2"):
            cls(1, 16, **kwargs)


def test_fixed_queue_defaults_and_slot_size_alias(
    fixed_queue_cls: type[FixedQueue] | type[FixedSpscQueue],
    shm_cleanup: Any,
) -> None:
    with shm_cleanup.track(fixed_queue_cls(capacity=4)) as default_q:
        assert default_q.record_size == 64
        assert default_q.slot_size == 64

    with shm_cleanup.track(fixed_queue_cls(capacity=4, slot_size=32)) as alias_q:
        assert alias_q.record_size == 32
        assert alias_q.slot_size == 32

    with shm_cleanup.track(fixed_queue_cls(capacity=4, record_size=32, slot_size=32)) as matched_q:
        assert matched_q.record_size == 32

    with pytest.raises(ValueError, match="must match"):
        fixed_queue_cls(capacity=4, record_size=16, slot_size=32)


def test_producer_claim_limit_validation_and_properties(
    mpmc_queue_cls: type[Queue] | type[FixedQueue],
    queue_factory: Any,
) -> None:
    q = queue_factory(mpmc_queue_cls, capacity=4, slot_size=16)
    assert q.producer_claim_limit is None

    q2 = queue_factory(mpmc_queue_cls, capacity=4, slot_size=16, producer_claim_limit=2)
    assert q2.producer_claim_limit == 2

    with pytest.raises(ValueError, match="producer_claim_limit must be greater than 0"):
        mpmc_queue_cls(4, 16, producer_claim_limit=0)


def test_object_queue_defaults_and_claim_limit_rules(
    queue_factory: Any,
    shm_cleanup: Any,
) -> None:
    with shm_cleanup.track(ObjectQueue()) as oq:
        assert oq.capacity == 512
        assert oq.slot_size == 65_536
        assert oq.spsc is False
        assert oq.producer_claim_limit is None
        assert oq.closed is False
        assert oq.empty() is True
        assert oq.full() is False
        assert oq.qsize() == 0

    mpmc_oq = queue_factory(ObjectQueue, capacity=4, slot_size=512, spsc=False, producer_claim_limit=2)
    assert mpmc_oq.spsc is False
    assert mpmc_oq.producer_claim_limit == 2

    spsc_oq = queue_factory(ObjectQueue, capacity=4, slot_size=512, spsc=True)
    assert spsc_oq.spsc is True
    assert spsc_oq.producer_claim_limit is None

    with pytest.raises(ValueError, match="spsc=True"):
        ObjectQueue(capacity=4, slot_size=512, spsc=True, producer_claim_limit=2)


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
def test_context_manager_and_close_semantics(
    spec: tuple[type[Any], dict[str, Any]],
    queue_factory: Any,
) -> None:
    cls, _ = spec
    q = _spawn_spec_queue(queue_factory, spec, capacity=4, slot_size=512 if cls is ObjectQueue else 8)
    item = _sample_item(cls, 8, tag=1)
    assert q.closed is False
    with q as entered:
        assert entered is q
        q.put(item)
        assert q.qsize() == 1
        assert q.get() == item
    assert q.closed is True
    q.close()  # idempotent
    with pytest.raises(RuntimeError, match="queue is closed"):
        q.put(item)
    with pytest.raises(RuntimeError, match="queue is closed"):
        q.get(block=False)


# ---------------------------------------------------------------------------
# 2. Single-message buffer protocol, empty/full, size checks, and timeouts
# ---------------------------------------------------------------------------


def test_polymorphic_put_accepts_bytes_and_buffers(
    native_queue_cls: type[Any],
    queue_factory: Any,
) -> None:
    q = queue_factory(native_queue_cls, capacity=8, slot_size=8)
    q.put(b"abcdefgh")
    q.put(bytearray(b"12345678"))
    raw = bytearray(b"__ABCDEFGH__")
    q.put(memoryview(raw)[2:10])
    arr = array.array("B", b"zzzzzzzz")
    q.put_nowait(arr)

    assert q.qsize() == 4
    assert q.get() == b"abcdefgh"
    assert q.get() == b"12345678"
    assert q.get_nowait() == b"ABCDEFGH"
    assert q.get_nowait() == b"zzzzzzzz"
    assert q.empty() is True


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
def test_non_blocking_empty_and_full_exceptions(
    spec: tuple[type[Any], dict[str, Any]],
    queue_factory: Any,
) -> None:
    cls, _ = spec
    q = _spawn_spec_queue(queue_factory, spec, capacity=2, slot_size=512 if cls is ObjectQueue else 4)
    with pytest.raises(std_queue.Empty):
        q.get_nowait()
    with pytest.raises(std_queue.Empty):
        q.get(block=False)
    with pytest.raises(std_queue.Empty):
        q.get(timeout=0.005)

    q.put_nowait(_sample_item(cls, 4, tag=1))
    q.put_nowait(_sample_item(cls, 4, tag=2))
    assert q.full() is True
    extra = _sample_item(cls, 4, tag=3)
    with pytest.raises(std_queue.Full):
        q.put_nowait(extra)
    with pytest.raises(std_queue.Full):
        q.put(extra, timeout=0.005)


def test_payload_size_validation(
    variable_queue_cls: type[Queue] | type[SpscQueue],
    fixed_queue_cls: type[FixedQueue] | type[FixedSpscQueue],
    object_queue_spsc: bool,
    queue_factory: Any,
) -> None:
    vq = queue_factory(variable_queue_cls, capacity=4, slot_size=4)
    vq.put(b"")
    assert vq.get() == b""
    with pytest.raises(ValueError, match="exceeds slot_size"):
        vq.put(b"12345")

    fq = queue_factory(fixed_queue_cls, capacity=4, record_size=4)
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.put(b"123")
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.put(b"12345")

    oq = queue_factory(ObjectQueue, capacity=4, slot_size=64, spsc=object_queue_spsc)
    with pytest.raises(ValueError, match="exceeds slot_size"):
        oq.put(b"x" * 128)
    oob_src = bytearray(b"y" * 128)
    with pytest.raises(ValueError, match="exceeding slot_size"):
        oq.put({"pb": pickle.PickleBuffer(oob_src)})
    # Out-of-band buffer views must be released on failure so source remains resizable.
    oob_src.extend(b"z")


def test_get_into_writes_mutable_buffers_without_losing_on_error(
    native_queue_cls: type[Any],
    queue_factory: Any,
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"12345678")
    with pytest.raises((TypeError, BufferError, ValueError)):
        q.get_into(b"readonly")
    non_contig = memoryview(bytearray(16))[::2]
    with pytest.raises(ValueError, match="C-contiguous"):
        q.get_into(non_contig)
    with pytest.raises(ValueError, match="smaller"):
        q.get_into(bytearray(4))

    target = bytearray(b"________xxxx")
    n = q.get_into(memoryview(target)[:8])
    assert n == 8
    assert bytes(target) == b"12345678xxxx"


def test_get_into_checks_runtime_message_length_and_zero_bytes(
    variable_queue_cls: type[Queue] | type[SpscQueue],
    queue_factory: Any,
) -> None:
    q = queue_factory(variable_queue_cls, capacity=4, slot_size=64)
    q.put(b"")
    assert q.get_into(bytearray(0), block=False) == 0

    q.put(b"hi")
    small = bytearray(4)
    assert q.get_into(small) == 2
    assert small[:2] == b"hi"

    q.put(b"123456")
    with pytest.raises(ValueError, match="smaller"):
        q.get_into(bytearray(4), block=False)
    with pytest.raises(ValueError, match="smaller"):
        q.get_into(bytearray(4), block=True, timeout=0.05)

    exact = bytearray(6)
    assert q.get_into(exact, block=True, timeout=0.05) == 6
    assert bytes(exact) == b"123456"


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
def test_timeout_validation_edges(
    spec: tuple[type[Any], dict[str, Any]],
    queue_factory: Any,
) -> None:
    cls, _ = spec
    q = _spawn_spec_queue(queue_factory, spec, capacity=2, slot_size=512 if cls is ObjectQueue else 4)
    item = _sample_item(cls, 4, tag=9)

    for invalid in (-1.0, -0.001, float("nan")):
        with pytest.raises(std_queue.Empty):
            q.get(block=False, timeout=invalid)
        with pytest.raises(ValueError, match="timeout"):
            q.get(block=True, timeout=invalid)
        with pytest.raises(ValueError, match="timeout"):
            q.put(item, block=True, timeout=invalid)
        with pytest.raises(ValueError, match="timeout"):
            q.put_many([item], block=True, timeout=invalid)
        with pytest.raises(ValueError, match="timeout"):
            q.get_many(1, block=True, timeout=invalid)
        if cls in NATIVE_QUEUES:
            with pytest.raises(ValueError, match="timeout"):
                q.get_into(bytearray(4), block=True, timeout=invalid)
            with pytest.raises(ValueError, match="timeout"):
                q.put_batch(b"abcd", block=True, timeout=invalid)
            with pytest.raises(ValueError, match="timeout"):
                q.get_batch_into(bytearray(4), block=True, timeout=invalid)
            with pytest.raises(ValueError, match="timeout"):
                q.claim_get(block=True, timeout=invalid)
        if cls in SPSC_QUEUES:
            with pytest.raises(ValueError, match="timeout"):
                q.claim_put(block=True, timeout=invalid)

    with pytest.raises(std_queue.Empty):
        q.get(block=False, timeout=0.5)
    q.put(item, block=False, timeout=0.5)
    assert q.get(block=True, timeout=1e300) == item
    q.put(item, block=True, timeout=float("inf"))
    assert q.get(block=True, timeout=float("inf")) == item


# ---------------------------------------------------------------------------
# 3. Inline (<= 64 KiB) vs Detached (> 64 KiB) boundary matrix
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
@pytest.mark.parametrize("size", ALL_BOUNDARY_SIZES)
def test_inline_and_detached_single_message_roundtrip(
    spec: tuple[type[Any], dict[str, Any]],
    size: int,
    queue_factory: Any,
) -> None:
    cls, _ = spec
    if cls in FIXED_QUEUES and size == 0:
        pytest.skip("Fixed queues require record_size > 0")

    q = _spawn_spec_queue(queue_factory, spec, capacity=4, slot_size=_slot_size_for(cls, size))
    data = _payload(size, tag=size & 0xFF)

    if cls is ObjectQueue:
        q.put(data)
        assert q.get() == data

        oob = bytearray(data)
        q.put({"size": size, "pb": pickle.PickleBuffer(oob)})
        got = q.get()
        assert got["size"] == size
        assert bytes(memoryview(got["pb"])) == data
        return

    # 1. put / get
    q.put(data)
    assert q.get() == data

    # 2. put / get_into
    q.put(data)
    dst = bytearray(size)
    assert q.get_into(dst) == size
    assert bytes(dst) == data

    # 3. put / claim_get
    q.put(data)
    with q.claim_get() as mv:
        assert len(mv) == size
        assert bytes(mv) == data

    # 4. claim_put / claim_get on SPSC
    if cls in SPSC_QUEUES:
        claim = q.claim_put(size)
        with claim as slot_mv:
            assert len(slot_mv) == size
            if size > 0:
                slot_mv[:] = data
        with q.claim_get() as read_mv:
            assert bytes(read_mv) == data


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
@pytest.mark.parametrize("size", NONZERO_BOUNDARY_SIZES)
def test_inline_and_detached_batch_roundtrip(
    spec: tuple[type[Any], dict[str, Any]],
    size: int,
    queue_factory: Any,
) -> None:
    cls, _ = spec
    q = _spawn_spec_queue(queue_factory, spec, capacity=2, slot_size=_slot_size_for(cls, size))
    p0 = _payload(size, tag=1)
    p1 = _payload(size, tag=2)

    if cls is ObjectQueue:
        items = [{"k": 0, "pb": pickle.PickleBuffer(bytearray(p0))}, {"k": 1, "pb": pickle.PickleBuffer(bytearray(p1))}]
        assert q.put_many(items) == 2
        got = q.get_many(2)
        assert [g["k"] for g in got] == [0, 1]
        assert [_unpacked_bytes(g) for g in got] == [p0, p1]

        assert q.put_many([p0] * 2) == 2
        assert q.get_many(2) == [p0, p0]
        return

    assert q.put_many([p0, p1]) == 2
    assert q.get_many(2) == [p0, p1]

    # Repeated pointer fast-path across inline and detached boundaries
    assert q.put_many([p0] * 2) == 2
    assert q.get_many(2) == [p0, p0]

    # Packed put_batch / get_batch_into
    packed = p0 + p1
    assert q.put_batch(packed) == 2
    out = bytearray(2 * size)
    assert q.get_batch_into(out) == 2
    assert bytes(out) == packed


# ---------------------------------------------------------------------------
# 4. Mirrored vs Unmirrored ring wraparound & capacity=1 / odd sizes
# ---------------------------------------------------------------------------


def test_mirrored_ring_wraparound_bulk_and_repeated_batches(
    native_queue_cls: type[Any],
    queue_factory: Any,
) -> None:
    # 64 * 4096 = 256 KiB, a multiple of both 4 KiB (x86_64) and 16 KiB (Apple Silicon) pages.
    slot_size = 4096
    capacity = 64
    q = queue_factory(native_queue_cls, capacity=capacity, slot_size=slot_size)

    # Advance ring head/tail to slot 50 so a 32-slot batch wraps across 64 -> 18.
    prime = bytes([0xAA]) * (50 * slot_size)
    assert q.put_batch(prime) == 50
    drain = bytearray(50 * slot_size)
    assert q.get_batch_into(drain) == 50
    assert bytes(drain) == prime

    wrap_src = b"".join(bytes([i & 0xFF]) * slot_size for i in range(32))
    assert q.put_batch(wrap_src) == 32
    wrap_dst = bytearray(32 * slot_size)
    assert q.get_batch_into(wrap_dst) == 32
    assert bytes(wrap_dst) == wrap_src

    # Full-ring wraparound starting at non-zero slot index (82 % 64 = 18 -> 18).
    full_src = b"".join(bytes([(i + 7) & 0xFF]) * slot_size for i in range(capacity))
    assert q.put_batch(full_src) == capacity
    assert q.full() is True
    full_dst = bytearray(capacity * slot_size)
    assert q.get_batch_into(full_dst) == capacity
    assert bytes(full_dst) == full_src
    assert q.empty() is True

    # Repeated fill across mirrored wraparound boundary (starting at slot 18, writing 56 slots).
    rep = _payload(slot_size, tag=0x5A)
    assert q.put_many([rep] * 56) == 56
    assert q.get_many(56) == [rep] * 56


@pytest.mark.parametrize(
    ("capacity", "slot_size"),
    [
        (4, 7),      # 28B total (< page_size)
        (8, 17),     # 136B odd size (< page_size)
        (64, 4095),  # 262,080B odd slot_size (> page_size, never a page multiple)
    ],
    ids=("cap4_slot7", "cap8_slot17", "cap64_slot4095"),
)
def test_unmirrored_ring_wraparound_odd_sizes_and_full_ring_wrap(
    native_queue_cls: type[Any],
    capacity: int,
    slot_size: int,
    queue_factory: Any,
) -> None:
    q = queue_factory(native_queue_cls, capacity=capacity, slot_size=slot_size)

    # Advance cursors to slot (capacity - 1) so the next batch wraps immediately.
    prime_count = capacity - 1
    prime = b"".join(_payload(slot_size, tag=i) for i in range(prime_count))
    assert q.put_batch(prime) == prime_count
    prime_out = bytearray(prime_count * slot_size)
    assert q.get_batch_into(prime_out) == prime_count
    assert bytes(prime_out) == prime

    # Full-ring wraparound: fills slots [cap-1, 0, 1, ..., cap-2] in one batch.
    full_msgs = [_payload(slot_size, tag=100 + i) for i in range(capacity)]
    full_packed = b"".join(full_msgs)
    assert q.put_batch(full_packed) == capacity
    assert q.full() is True
    full_out = bytearray(capacity * slot_size)
    assert q.get_batch_into(full_out) == capacity
    assert bytes(full_out) == full_packed

    # Repeated & distinct put_many across wraparound boundary.
    rep = _payload(slot_size, tag=0x33)
    assert q.put_many([rep] * capacity) == capacity
    assert q.get_many(capacity) == [rep] * capacity

    assert q.put_many(full_msgs) == capacity
    assert q.get_many(capacity) == full_msgs


def test_capacity_one_and_two_wraparound_bounds(queue_factory: Any) -> None:
    # SPSC native queues allow capacity=1
    for cls in SPSC_QUEUES:
        q = queue_factory(cls, capacity=1, slot_size=8)
        for i in range(10):
            msg = f"m{i:07d}".encode()
            q.put(msg)
            assert q.full() is True
            with pytest.raises(std_queue.Full):
                q.put(msg, block=False)
            assert q.get() == msg
            assert q.empty() is True
        # Batch and claim operations at capacity=1
        assert q.put_batch(b"12345678") == 1
        out = bytearray(8)
        assert q.get_batch_into(out) == 1
        assert bytes(out) == b"12345678"
        with q.claim_put(8) as dst:
            dst[:] = b"claimed!"
        with q.claim_get() as src:
            assert bytes(src) == b"claimed!"

    # ObjectQueue(spsc=True) also supports capacity=1
    oq1 = queue_factory(ObjectQueue, capacity=1, slot_size=512, spsc=True)
    for i in range(6):
        obj = {"round": i, "pb": pickle.PickleBuffer(bytearray(f"v{i}".encode() * 8))}
        oq1.put(obj)
        assert oq1.full() is True
        with pytest.raises(std_queue.Full):
            oq1.put_nowait({"overflow": True})
        got = oq1.get()
        assert got["round"] == i
        assert bytes(memoryview(got["pb"])) == f"v{i}".encode() * 8
        assert oq1.empty() is True

    # MPMC queues require capacity >= 2
    for cls in MPMC_QUEUES:
        q = queue_factory(cls, capacity=2, slot_size=8)
        for i in range(10):
            a = f"a{i:07d}".encode()
            b = f"b{i:07d}".encode()
            q.put(a)
            q.put(b)
            assert q.qsize() == 2
            assert q.full() is True
            with pytest.raises(std_queue.Full):
                q.put(a, block=False)
            assert q.get() == a
            assert q.get() == b
            assert q.empty() is True


# ---------------------------------------------------------------------------
# 5. Batch operations, empty batches on open/closed, .sent attribution, strides
# ---------------------------------------------------------------------------


def test_put_many_and_get_many_across_sequences_iterables_and_repeats(
    variable_queue_cls: type[Queue] | type[SpscQueue],
    fixed_queue_cls: type[FixedQueue] | type[FixedSpscQueue],
    object_queue_spsc: bool,
    queue_factory: Any,
) -> None:
    vq = queue_factory(variable_queue_cls, capacity=8, slot_size=8)
    assert vq.put_many([]) == 0
    assert vq.put_many(()) == 0
    assert vq.put_many(x for x in ()) == 0
    with pytest.raises(ValueError, match="max_messages must be greater than 0"):
        vq.get_many(0)

    assert vq.put_many([b"a", bytearray(b"bb"), memoryview(b"__ccc")[2:]]) == 3
    assert vq.get_many(2) == [b"a", b"bb"]
    assert vq.get_many(4) == [b"ccc"]

    assert vq.put_many([b"xy"] * 4) == 4
    assert vq.get_many(4) == [b"xy"] * 4

    assert vq.put_many(f"g{i}".encode() for i in range(3)) == 3
    assert vq.get_many(3) == [b"g0", b"g1", b"g2"]

    fq = queue_factory(fixed_queue_cls, capacity=8, record_size=4)
    assert fq.put_many([]) == 0
    with pytest.raises(ValueError, match="max_messages must be greater than 0"):
        fq.get_many(0)
    assert fq.put_many([b"aaaa", bytearray(b"bbbb"), b"cccc"]) == 3
    assert fq.get_many(2) == [b"aaaa", b"bbbb"]
    assert fq.get_many(2) == [b"cccc"]
    assert fq.put_many((b"zzzz",) * 4) == 4
    assert fq.get_many(4) == [b"zzzz"] * 4

    oq = queue_factory(ObjectQueue, capacity=8, slot_size=512, spsc=object_queue_spsc)
    assert oq.put_many([]) == 0
    with pytest.raises(ValueError, match="max_messages must be greater than 0"):
        oq.get_many(0)
    assert oq.put_many({"i": i} for i in range(3)) == 3
    assert oq.get_many(3) == [{"i": 0}, {"i": 1}, {"i": 2}]


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
def test_empty_batch_on_open_full_and_closed_queues(
    spec: tuple[type[Any], dict[str, Any]],
    queue_factory: Any,
) -> None:
    cls, _ = spec
    q = _spawn_spec_queue(queue_factory, spec, capacity=2, slot_size=512 if cls is ObjectQueue else 4)

    # Open queue (even when full): put_many([]) returns 0 cleanly
    q.put(_sample_item(cls, 4, tag=1))
    q.put(_sample_item(cls, 4, tag=2))
    assert q.full() is True
    assert q.put_many([], block=False) == 0
    assert q.put_many([], block=True, timeout=0.05) == 0

    if cls in VARIABLE_QUEUES:
        # Zero-stride explicit count sends empty byte records on variable queues
        q.get()
        assert q.put_batch(b"", max_messages=1, stride=0) == 1
        assert q.qsize() == 2

    q.close()

    # Empty iterables on a closed queue MUST raise closed RuntimeError with .sent == 0
    for empty_iterable in ([], (), (x for x in ())):
        with pytest.raises(RuntimeError, match="queue is closed") as exc_nb:
            q.put_many(empty_iterable, block=False)
        assert getattr(exc_nb.value, "sent", None) == 0

    with pytest.raises(RuntimeError, match="queue is closed") as exc_blk:
        q.put_many([], block=True, timeout=0.05)
    assert getattr(exc_blk.value, "sent", None) == 0

    if cls in NATIVE_QUEUES:
        with pytest.raises(RuntimeError, match="queue is closed") as exc_pb_nb:
            q.put_batch(b"1234", block=False)
        assert getattr(exc_pb_nb.value, "sent", None) == 0

        with pytest.raises(RuntimeError, match="queue is closed") as exc_pb_blk:
            q.put_batch(b"1234", block=True, timeout=0.05)
        assert getattr(exc_pb_blk.value, "sent", None) == 0

        # Zero-length buffer or max_messages=0 is rejected by argument validation
        with pytest.raises(ValueError, match="max_messages must be greater than 0"):
            q.put_batch(b"")
        with pytest.raises(ValueError, match="max_messages must be greater than 0"):
            q.put_batch(b"1234", max_messages=0)
        with pytest.raises(TypeError):
            q.put_batch([])  # type: ignore[arg-type]

        if cls in VARIABLE_QUEUES:
            with pytest.raises(RuntimeError, match="queue is closed") as exc_z:
                q.put_batch(b"", max_messages=2, stride=0)
            assert getattr(exc_z.value, "sent", None) == 0


def test_non_blocking_partial_put_many_and_put_batch(
    native_queue_cls: type[Any],
    queue_factory: Any,
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=4)
    q.put(b"0000")
    q.put(b"1111")
    sent = q.put_many([b"2222", b"3333", b"4444"], block=False)
    assert sent == 2
    with pytest.raises(std_queue.Full) as full_exc:
        q.put_many([b"4444"], block=False)
    assert getattr(full_exc.value, "sent", None) == 0
    assert q.get_many(4) == [b"0000", b"1111", b"2222", b"3333"]

    q.put(b"aaaa")
    q.put(b"bbbb")
    sent_batch = q.put_batch(b"ccccddddeeee", block=False)
    assert sent_batch == 2
    with pytest.raises(std_queue.Full) as full_batch_exc:
        q.put_batch(b"eeee", block=False)
    assert getattr(full_batch_exc.value, "sent", None) == 0
    assert q.get_many(4) == [b"aaaa", b"bbbb", b"cccc", b"dddd"]


@pytest.mark.parametrize("spec", QUEUE_SPECS, ids=QUEUE_SPEC_IDS)
def test_put_many_and_put_batch_attach_sent_on_error(
    spec: tuple[type[Any], dict[str, Any]],
    queue_factory: Any,
) -> None:
    cls, _ = spec
    q = _spawn_spec_queue(queue_factory, spec, capacity=2, slot_size=512 if cls is ObjectQueue else 4)
    m0 = _sample_item(cls, 4, tag=0)
    m1 = _sample_item(cls, 4, tag=1)
    m2 = _sample_item(cls, 4, tag=2)
    m3 = _sample_item(cls, 4, tag=3)

    q.put(m0)
    q.put(m1)

    with pytest.raises(std_queue.Full) as cm_nb:
        q.put_many([m2], block=False)
    assert getattr(cm_nb.value, "sent", None) == 0

    if cls in NATIVE_QUEUES:
        with pytest.raises(std_queue.Full) as cm_pb_nb:
            q.put_batch(b"aaaa", block=False)
        assert getattr(cm_pb_nb.value, "sent", None) == 0

    assert q.get() == m0
    with pytest.raises(std_queue.Full) as cm_part:
        q.put_many([m2, m3], block=True, timeout=0.02)
    assert getattr(cm_part.value, "sent", None) == 1
    assert q.get() == m1
    assert q.get() == m2

    # Repeated sequence partial .sent attribution
    q.put(m0)
    with pytest.raises(std_queue.Full) as cm_rep:
        q.put_many([m2] * 2, block=True, timeout=0.02)
    assert getattr(cm_rep.value, "sent", None) == 1
    assert q.get() == m0
    assert q.get() == m2

    if cls in NATIVE_QUEUES:
        q.put(b"0000")
        with pytest.raises(std_queue.Full) as cm_pb_part:
            q.put_batch(b"ccccdddd", max_messages=2, block=True, timeout=0.02)
        assert getattr(cm_pb_part.value, "sent", None) == 1

    q.close()
    with pytest.raises(RuntimeError, match="queue is closed") as cm_closed_nb:
        q.put_many([m3], block=False)
    assert getattr(cm_closed_nb.value, "sent", None) == 0

    if cls in NATIVE_QUEUES:
        with pytest.raises(RuntimeError, match="queue is closed") as cm_closed_pb:
            q.put_batch(b"eeee", block=True, timeout=0.05)
        assert getattr(cm_closed_pb.value, "sent", None) == 0


def test_put_batch_and_get_batch_into_stride_inference_2d_and_lengths(
    native_queue_cls: type[Any],
    variable_queue_cls: type[Queue] | type[SpscQueue],
    fixed_queue_cls: type[FixedQueue] | type[FixedSpscQueue],
    queue_factory: Any,
) -> None:
    # 1. Default 1D stride inference across all 4 native queues
    nq = queue_factory(native_queue_cls, capacity=8, slot_size=4)
    packed = b"AAAABBBBCCCC"
    assert nq.put_batch(packed) == 3
    out = bytearray(12)
    assert nq.get_batch_into(out) == 3
    assert bytes(out) == packed

    with pytest.raises(ValueError, match="multiple of stride"):
        nq.put_batch(b"12345")
    with pytest.raises(ValueError, match="smaller than required"):
        nq.put_batch(b"1234", max_messages=2)

    # 2. 2D memoryview shape=(rows, cols) automatic stride & max_messages inference
    vq2 = queue_factory(variable_queue_cls, capacity=8, slot_size=16)
    src_raw = bytearray(b"row0____row1____row2____")
    src_2d = memoryview(src_raw).cast("B", shape=(3, 8))
    assert vq2.put_batch(src_2d) == 3

    dst_raw = bytearray(24)
    dst_2d = memoryview(dst_raw).cast("B", shape=(3, 8))
    lengths = array.array("Q", [0, 0, 0])
    assert vq2.get_batch_into(dst_2d, lengths=lengths) == 3
    assert lengths.tolist() == [8, 8, 8]
    assert dst_raw == src_raw

    with pytest.raises(ValueError, match="exceeds slot_size"):
        vq2.put_batch(memoryview(bytearray(40)).cast("B", shape=(2, 20)))

    fq2 = queue_factory(fixed_queue_cls, capacity=8, record_size=8)
    assert fq2.put_batch(src_2d) == 3
    fq_dst = bytearray(24)
    fq_lens = array.array("Q", [0, 0, 0])
    assert fq2.get_batch_into(memoryview(fq_dst).cast("B", shape=(3, 8)), lengths=fq_lens) == 3
    assert fq_lens.tolist() == [8, 8, 8]
    assert fq_dst == src_raw

    with pytest.raises(ValueError, match="must equal record_size"):
        fq2.put_batch(memoryview(bytearray(12)).cast("B", shape=(3, 4)))
    with pytest.raises(ValueError, match="must equal record_size"):
        fq2.put_batch(b"12345678", max_messages=1, stride=4)
    with pytest.raises(ValueError, match="must equal record_size"):
        fq2.get_batch_into(bytearray(8), max_messages=1, stride=4)


def test_variable_batch_lengths_check_true_false_and_truncation(
    variable_queue_cls: type[Queue] | type[SpscQueue],
    queue_factory: Any,
) -> None:
    q = queue_factory(variable_queue_cls, capacity=8, slot_size=8)
    q.put_many([b"a", b"bb", b"ccccc"])

    # Invalid lengths buffers rejected before consuming
    with pytest.raises(ValueError, match="lengths buffer"):
        q.get_batch_into(bytearray(24), 3, lengths=array.array("Q", [0, 0]))
    with pytest.raises(ValueError, match="writable"):
        q.get_batch_into(bytearray(24), 3, lengths=bytes(24))
    with pytest.raises(ValueError, match="uint64"):
        q.get_batch_into(bytearray(24), 3, lengths=array.array("I", [0, 0, 0]))
    with pytest.raises(ValueError, match="one-dimensional"):
        q.get_batch_into(
            bytearray(24),
            3,
            lengths=memoryview(bytearray(32)).cast("Q", shape=(2, 2)),
        )

    # check=True: returns valid prefix [b"a", b"bb"] before oversized b"ccccc"
    prefix_buf = bytearray(12)
    assert q.get_batch_into(prefix_buf, 3, stride=4, check=True) == 2
    assert prefix_buf[0:1] == b"a"
    assert prefix_buf[4:6] == b"bb"
    with pytest.raises(ValueError, match="exceeds"):
        q.get_batch_into(bytearray(12), 1, stride=4, check=True)
    assert q.get() == b"ccccc"

    # Sliced lengths view
    q.put_many([b"a", b"bb", b"ccccc"])
    out = bytearray(b"." * 24)
    raw_lens = bytearray(32)
    lens_view = memoryview(raw_lens)[8:32].cast("Q")
    assert q.get_batch_into(out, 3, lengths=lens_view) == 3
    assert lens_view.tolist() == [1, 2, 5]
    assert out[0:1] == b"a"
    assert out[8:10] == b"bb"
    assert out[16:21] == b"ccccc"

    # Stale padding in ring slots must NOT leak when shorter messages reuse slots
    q.put_many([b"XXXXXXXX", b"YYYYYYYY"])
    _ = q.get_many(2)
    q.put_many([b"1", b"22"])
    sentinel = bytearray(b"?" * 16)
    assert q.get_batch_into(sentinel, 2) == 2
    assert sentinel[0:8] == b"1???????"
    assert sentinel[8:16] == b"22??????"

    # check=False with lengths buffer and packed stride
    q.put_many([b"a", b"bb", b"ccccc"])
    out2 = bytearray(24)
    lens2 = array.array("Q", [0, 0, 0])
    assert q.get_batch_into(out2, 3, stride=8, lengths=lens2, check=False) == 3
    assert list(lens2) == [1, 2, 5]

    q.put_many([b"a", b"bb", b"ccc"])
    packed = bytearray(12)
    packed_lens = array.array("Q", [0, 0, 0])
    assert q.get_batch_into(packed, 3, stride=4, lengths=packed_lens, check=False) == 3
    assert list(packed_lens) == [1, 2, 3]
    assert packed[0:1] == b"a"
    assert packed[4:6] == b"bb"
    assert packed[8:11] == b"ccc"

    # check=False with oversized payload truncates copy to stride while reporting original length
    q.put_many([b"1234567", b"ok"])
    trunc_buf = bytearray(b"_" * 8)
    trunc_lens = array.array("Q", [0, 0])
    assert q.get_batch_into(trunc_buf, 2, stride=4, lengths=trunc_lens, check=False) == 2
    assert list(trunc_lens) == [7, 2]
    assert trunc_buf == b"1234ok__"

    # Zero-stride batch transfer on variable queues
    assert q.put_batch(b"", max_messages=2, stride=0) == 2
    z_lens = array.array("Q", [99, 99])
    assert q.get_batch_into(bytearray(0), 2, stride=0, lengths=z_lens) == 2
    assert list(z_lens) == [0, 0]


@pytest.mark.parametrize("stride", (4, 8))
def test_unchecked_batch_never_copies_previous_records_padding(
    variable_queue_cls: type[Queue] | type[SpscQueue],
    stride: int,
    queue_factory: Any,
) -> None:
    q = queue_factory(variable_queue_cls, capacity=2, slot_size=8)
    q.put_many([b"XXXXXXXX", b"YYYYYYYY"])
    q.get_many(2, block=False)
    q.put_many([b"a", b"bc"])
    output = bytearray(b"?" * (2 * stride))
    lengths = array.array("Q", [0, 0])
    count = q.get_batch_into(
        output,
        lengths=lengths,
        stride=stride,
        check=False,
        block=False,
    )
    assert count == 2
    assert lengths.tolist() == [1, 2]
    assert output[:1] == b"a"
    assert output[stride : stride + 2] == b"bc"
    assert b"X" not in output
    assert b"Y" not in output


@pytest.mark.skipif(
    sys.version_info < (3, 12),
    reason="Python 3.12+ custom __buffer__ protocol required",
)
def test_put_many_mixed_mutating_list_is_safe(
    variable_queue_cls: type[Queue] | type[SpscQueue],
    queue_factory: Any,
) -> None:
    class MutatingBuffer:
        def __init__(self, payload: bytes, action: Any) -> None:
            self.payload = payload
            self.action = action

        def __buffer__(self, flags: int) -> memoryview:
            self.action()
            return memoryview(self.payload)

    q = queue_factory(variable_queue_cls, capacity=8, slot_size=32)
    items: list[object] = []

    def realloc_and_swap() -> None:
        items[2] = ("dyna" + "mite").encode()
        items.extend([b"extra"] * 256)

    def drop_list_refs() -> None:
        items.clear()

    items.extend(
        [
            ("head" + "-0").encode(),
            MutatingBuffer(b"mid-1", realloc_and_swap),
            b"placeholder",
            MutatingBuffer(b"tail-3", drop_list_refs),
        ]
    )
    assert q.put_many(items) == 4
    assert q.get_many(4) == [b"head-0", b"mid-1", b"dynamite", b"tail-3"]

    solo: list[object] = []
    solo.append(MutatingBuffer(b"solo-0", solo.clear))
    assert q.put_many(solo) == 1
    assert q.get() == b"solo-0"


@pytest.mark.parametrize("cls", MPMC_QUEUES, ids=lambda c: c.__name__)
@pytest.mark.parametrize("count", (8, 1 << 17), ids=("inline_8", "detached_128k"))
@pytest.mark.parametrize("method", ("put_many", "put_batch"))
def test_deadline_applies_across_successful_partial_sends(
    cls: type[Queue] | type[FixedQueue],
    count: int,
    method: str,
    queue_factory: Any,
) -> None:
    messages: Any = [b"x"] * count if method == "put_many" else bytes(count)
    q = queue_factory(cls, capacity=4, slot_size=1, producer_claim_limit=1)
    q.put_nowait(b"p")

    ready = threading.Event()

    def trickle_drain() -> None:
        ready.set()
        deadline = time.monotonic() + 2.0
        while not q.full() and time.monotonic() < deadline:
            time.sleep(0.0002)
        q.get_nowait()
        while not q.full() and time.monotonic() < deadline:
            time.sleep(0.0002)
        q.get_nowait()

    drainer = threading.Thread(target=trickle_drain, daemon=True)
    drainer.start()
    try:
        assert ready.wait(timeout=2.0)
        with pytest.raises(std_queue.Full) as caught:
            getattr(q, method)(messages, timeout=0.15)
    finally:
        drainer.join(timeout=2.0)

    assert not drainer.is_alive()
    assert getattr(caught.value, "sent", None) == 5
    assert q.qsize() == 4


# ---------------------------------------------------------------------------
# 6. Closed-queue draining across all queue types and consumer methods
# ---------------------------------------------------------------------------


def test_close_drains_native_queued_items_before_raising_closed(
    native_queue_cls: type[Any],
    queue_factory: Any,
) -> None:
    q = queue_factory(native_queue_cls, capacity=8, slot_size=4)
    q.put_many([b"aaa1", b"bbb2", b"ccc3", b"ddd4", b"eee5", b"fff6"])
    q.close()

    with pytest.raises(RuntimeError, match="closed"):
        q.put(b"nope", block=False)
    with pytest.raises(RuntimeError, match="closed") as exc_pm:
        q.put_many([b"nope"], block=False)
    assert getattr(exc_pm.value, "sent", None) == 0
    with pytest.raises(RuntimeError, match="closed") as exc_pb:
        q.put_batch(b"nope", block=False)
    assert getattr(exc_pb.value, "sent", None) == 0
    if hasattr(q, "claim_put"):
        with pytest.raises(RuntimeError, match="closed"):
            q.claim_put(4, block=False)

    assert q.get(block=False) == b"aaa1"
    buf = bytearray(4)
    assert q.get_into(buf, block=False) == 4
    assert bytes(buf) == b"bbb2"
    with q.claim_get(block=False) as view:
        assert bytes(view) == b"ccc3"
    assert q.get_many(1, block=False) == [b"ddd4"]

    # Partial get_batch_into on a closed queue returns remaining count cleanly
    batch_out = bytearray(16)
    assert q.get_batch_into(batch_out, 4, block=False) == 2
    assert bytes(batch_out[:8]) == b"eee5fff6"

    # Once drained, every consumer method raises RuntimeError("queue is closed")
    for call in (
        lambda: q.get(block=False),
        lambda: q.get(block=True, timeout=0.1),
        lambda: q.get_nowait(),
        lambda: q.get_into(buf, block=False),
        lambda: q.get_into(buf, block=True, timeout=0.1),
        lambda: q.get_many(1, block=False),
        lambda: q.get_many(1, block=True, timeout=0.1),
        lambda: q.get_batch_into(batch_out, 1, block=False),
        lambda: q.get_batch_into(batch_out, 1, block=True, timeout=0.1),
        lambda: q.claim_get(block=False),
        lambda: q.claim_get(block=True, timeout=0.1),
    ):
        with pytest.raises(RuntimeError, match="queue is closed"):
            call()


def test_close_drains_variable_queue_partial_get_many_and_preserves_undersized(
    variable_queue_cls: type[Queue] | type[SpscQueue],
    queue_factory: Any,
) -> None:
    q = queue_factory(variable_queue_cls, capacity=8, slot_size=8)
    q.put_many([b"a", b"bb", b"cccccc"])
    q.close()

    with pytest.raises(ValueError, match="smaller"):
        q.get_into(bytearray(0), block=False)
    assert q.get_many(2, block=False) == [b"a", b"bb"]

    with pytest.raises(ValueError, match="exceeds"):
        q.get_batch_into(bytearray(8), 2, stride=4, check=True, block=False)
    assert q.get_many(4, block=False) == [b"cccccc"]

    with pytest.raises(RuntimeError, match="queue is closed"):
        q.get_many(1, block=False)


def test_close_drains_object_queue_before_raising_closed(
    object_queue_spsc: bool,
    queue_factory: Any,
) -> None:
    oq = queue_factory(ObjectQueue, capacity=8, slot_size=1024, spsc=object_queue_spsc)
    oq.put({"k": 1})
    oq.put({"k": 2, "pb": pickle.PickleBuffer(bytearray(b"oob-closed"))})
    oq.put({"k": 3})
    oq.put({"k": 4})
    oq.close()

    with pytest.raises(RuntimeError, match="queue is closed"):
        oq.put({"k": 9}, block=False)
    with pytest.raises(RuntimeError, match="queue is closed") as exc_empty:
        oq.put_many([], block=False)
    assert getattr(exc_empty.value, "sent", None) == 0

    assert oq.get(block=False) == {"k": 1}
    got2 = oq.get(block=True, timeout=0.1)
    assert got2["k"] == 2
    assert bytes(memoryview(got2["pb"])) == b"oob-closed"
    assert oq.get_many(10, block=False) == [{"k": 3}, {"k": 4}]

    for call in (
        lambda: oq.get(block=False),
        lambda: oq.get(block=True, timeout=0.1),
        lambda: oq.get_nowait(),
        lambda: oq.get_many(1, block=False),
        lambda: oq.get_many(1, block=True, timeout=0.1),
    ):
        with pytest.raises(RuntimeError, match="queue is closed"):
            call()


# ---------------------------------------------------------------------------
# 7. Zero-copy claim_get / claim_put lifecycle, sub-views, and active guards
# ---------------------------------------------------------------------------


def test_claim_get_zero_copy_read_and_post_exit_invalidation(
    native_queue_cls: type[Any],
    queue_factory: Any,
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"12345678")
    claim = q.claim_get()
    assert claim.nbytes == 8
    assert len(claim) == 8
    with claim as mv:
        assert isinstance(mv, memoryview)
        assert mv.readonly is True
        assert len(mv) == 8
        assert bytes(mv) == b"12345678"
        with pytest.raises(RuntimeError, match="already entered"):
            claim.__enter__()

    assert q.empty() is True
    with pytest.raises(ValueError):
        _ = mv[0]
    with pytest.raises(RuntimeError, match="already closed"):
        claim.__enter__()
    claim.release()  # idempotent

    # Dropping or releasing an unentered read claim frees the slot
    q.put(b"abcdefgh")
    unentered = q.claim_get()
    unentered.release()
    assert q.empty() is True

    q.put(b"ijklmnop")
    dropped = q.claim_get()
    del dropped
    gc.collect()
    assert q.empty() is True


def test_claim_get_leaked_subview_defers_slot_release(
    native_queue_cls: type[Any],
    queue_factory: Any,
) -> None:
    q = queue_factory(native_queue_cls, capacity=2, slot_size=8)
    q.put(b"abcdefgh")
    claim = q.claim_get()
    leaked: memoryview | None = None
    with pytest.raises(BufferError):
        with claim as mv:
            leaked = mv[:4]
    assert leaked is not None
    assert bytes(leaked) == b"abcd"

    if native_queue_cls in SPSC_QUEUES:
        assert q.qsize() == 1
        with pytest.raises(RuntimeError, match="claim_get"):
            q.get(block=False)
        leaked.release()
        claim.release()
        assert q.qsize() == 0
    else:
        # MPMC advances dequeue_pos on claim_get, pinning slot 0 until leaked view closes
        q.put_nowait(b"11111111")
        with pytest.raises(std_queue.Full):
            q.put_nowait(b"22222222")
        leaked.release()
        claim.release()
        q.put_nowait(b"22222222")
        assert q.get_many(2, block=False) == [b"11111111", b"22222222"]

    # Exception inside claim_get with leaked subview preserves user exception and defers release
    q.put(b"ABCDEFGH")
    claim2 = q.claim_get()
    leaked2: memoryview | None = None
    with pytest.raises(KeyError, match="user-err"):
        with claim2 as mv2:
            leaked2 = mv2[:2]
            raise KeyError("user-err")
    assert leaked2 is not None
    assert bytes(leaked2) == b"AB"
    leaked2.release()
    claim2.release()


def test_claim_put_commit_dynamic_length_abort_and_exception(queue_factory: Any) -> None:
    q = queue_factory(SpscQueue, capacity=4, slot_size=32)

    # 1. Fixed length auto-commits on clean exit
    claim_fixed = q.claim_put(5)
    assert claim_fixed.slot_size == 32
    assert claim_fixed.nbytes == 5
    assert len(claim_fixed) == 5
    with claim_fixed as dst:
        dst[:] = b"hello"
    assert q.get() == b"hello"

    # 2. Zero-length claim_put(0) auto-commits empty message
    with q.claim_put(0) as z_dst:
        assert len(z_dst) == 0
    assert q.get() == b""

    # 3. Exception inside `with` aborts without publishing (even if commit was called)
    with pytest.raises(RuntimeError, match="boom"):
        claim_exc = q.claim_put()
        with claim_exc as dst:
            dst[:5] = b"dirty"
            claim_exc.commit(5)
            raise RuntimeError("boom")
    assert q.empty() is True

    # 4. Dynamic commit length on variable SpscQueue
    claim = q.claim_put()
    assert claim.nbytes is None
    assert len(claim) == 32
    with claim as dst:
        assert len(dst) == 32
        dst[:7] = b"dynamic"
        claim.commit(7)
        assert claim.nbytes == 7
    assert q.get() == b"dynamic"
    with pytest.raises(RuntimeError, match="already closed"):
        claim.commit(1)

    # 5. Dynamic commit(0) publishes empty payload
    claim_zero = q.claim_put()
    with claim_zero:
        claim_zero.commit(0)
    assert q.get() == b""

    # 6. Explicit abort() inside `with` discards without publishing
    claim2 = q.claim_put(4)
    with claim2 as dst:
        dst[:] = b"skip"
        claim2.abort()
    assert q.empty() is True

    # 7. Explicit abort() before __enter__ releases lock and blocks __enter__
    claim3 = q.claim_put(4)
    claim3.abort()
    with pytest.raises(RuntimeError, match="already closed"):
        claim3.__enter__()
    q.put(b"ok")
    assert q.get() == b"ok"

    # 8. FixedSpscQueue claim_put rules
    fq = queue_factory(FixedSpscQueue, capacity=4, record_size=8)
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.claim_put(4)
    fq.put(b"01234567")  # producer lock was not left dangling by invalid length
    assert fq.get() == b"01234567"

    fclaim = fq.claim_put()
    assert fclaim.slot_size == 8
    assert fclaim.nbytes == 8
    with fclaim as fdst:
        assert len(fdst) == 8
        with pytest.raises(ValueError, match="must equal record_size"):
            fclaim.commit(4)
        fclaim.commit(8)
        fdst[:] = b"FIXED123"
    assert fq.get() == b"FIXED123"

    with fq.claim_put(8) as fdst2:
        fdst2[:] = b"EXACT888"
    assert fq.get() == b"EXACT888"

    with pytest.raises(RuntimeError, match="exc-fixed"):
        with fq.claim_put() as fdst3:
            fdst3[:] = b"ABORTED!"
            raise RuntimeError("exc-fixed")
    assert fq.empty() is True


def test_commit_length_cannot_exceed_exported_view(queue_factory: Any) -> None:
    q = queue_factory(SpscQueue, capacity=1, slot_size=8)
    q.put(b"previous")
    assert q.get_nowait() == b"previous"
    claim = q.claim_put(2)
    with claim as view:
        assert len(view) == 2
        view[:] = b"xy"
        with pytest.raises(ValueError):
            claim.commit(8)
        claim.commit(2)
    assert q.get_nowait() == b"xy"


def test_spsc_active_claim_guards_and_commit_requirements(
    spsc_queue_cls: type[SpscQueue] | type[FixedSpscQueue],
    queue_factory: Any,
) -> None:
    q = queue_factory(spsc_queue_cls, capacity=4, slot_size=16)

    # Seed one item so we can verify consumer operations stay unblocked during claim_put
    q.put(b"s" * 16)

    with q.claim_put() if spsc_queue_cls is FixedSpscQueue else q.claim_put(4) as dst:
        dst[:] = b"g" * len(dst)
        with pytest.raises(RuntimeError, match="claim_put"):
            q.put(b"x" * len(dst))
        with pytest.raises(RuntimeError, match="claim_put"):
            q.put_many([b"x" * len(dst)])
        with pytest.raises(RuntimeError, match="claim_put"):
            q.put_batch(b"x" * 16)
        with pytest.raises(RuntimeError, match="claim_put"):
            q.claim_put()
        # Consumer side remains independent while producer holds claim_put
        assert q.get_nowait() == b"s" * 16

    assert q.get() == b"g" * (16 if spsc_queue_cls is FixedSpscQueue else 4)

    # Unentered claim_put clears producer lock when dropped
    dangling = q.claim_put() if spsc_queue_cls is FixedSpscQueue else q.claim_put(4)
    with pytest.raises(RuntimeError, match="claim_put"):
        q.put(b"b" * 16)
    del dangling
    gc.collect()
    q.put(b"o" * 16)
    assert q.get() == b"o" * 16

    # Leaked sub-view from claim_put keeps slot locked until sub-view is released
    leaked_put: memoryview | None = None
    with pytest.raises(BufferError):
        with (q.claim_put() if spsc_queue_cls is FixedSpscQueue else q.claim_put(4)) as dst:
            dst[:] = b"l" * len(dst)
            leaked_put = dst[:2]
    assert leaked_put is not None
    assert q.empty() is True
    with pytest.raises(RuntimeError, match="claim_put"):
        q.put(b"w" * 16)
    leaked_put.release()
    q.put(b"u" * 16)
    assert q.get() == b"u" * 16

    # Exception inside claim_put with leaked subview preserves exception and defers unlock
    leaked_exc: memoryview | None = None
    with pytest.raises(KeyError, match="put-err"):
        with (q.claim_put() if spsc_queue_cls is FixedSpscQueue else q.claim_put(4)) as dst:
            leaked_exc = dst[:2]
            raise KeyError("put-err")
    assert leaked_exc is not None
    with pytest.raises(RuntimeError, match="claim_put"):
        q.put(b"z" * 16)
    leaked_exc.release()
    assert q.empty() is True

    # Active claim_get blocks all consumer operations, while producer stays unblocked
    q.put(b"a" * 16)
    with q.claim_get() as src:
        assert bytes(src) == b"a" * 16
        with pytest.raises(RuntimeError, match="claim_get"):
            q.get(block=False)
        with pytest.raises(RuntimeError, match="claim_get"):
            q.get_into(bytearray(16), block=False)
        with pytest.raises(RuntimeError, match="claim_get"):
            q.get_many(1, block=False)
        with pytest.raises(RuntimeError, match="claim_get"):
            q.get_batch_into(bytearray(16), 1, block=False)
        with pytest.raises(RuntimeError, match="claim_get"):
            q.claim_get(block=False)
        # Producer can still enqueue while consumer holds claim_get
        q.put_nowait(b"p" * 16)
    assert q.get_nowait() == b"p" * 16

    # Non-blocking / timed-out claim failures must NOT leak claim locks
    with pytest.raises(std_queue.Empty):
        q.claim_get(block=False)
    with pytest.raises(std_queue.Empty):
        q.claim_get(block=True, timeout=0.005)
    q.put_many([b"1" * 16] * 4)
    with pytest.raises(std_queue.Full):
        q.claim_put(block=False)
    with pytest.raises(std_queue.Full):
        q.claim_put(block=True, timeout=0.005)
    assert len(q.get_many(4)) == 4


def test_spsc_variable_claim_put_requires_commit_or_abort_and_close_rejects_publish(
    queue_factory: Any,
) -> None:
    q = queue_factory(SpscQueue, capacity=4, slot_size=16)
    with pytest.raises(ValueError, match="commit"):
        with q.claim_put() as dst:
            dst[:3] = b"bad"
    assert q.empty() is True
    q.put(b"after-abort")
    assert q.get() == b"after-abort"

    claim = q.claim_put()
    with claim:
        claim.abort()
    assert q.empty() is True

    with pytest.raises(ValueError, match="exceeds slot_size"):
        q.claim_put(17)
    q.put(b"still-ok")
    assert q.get() == b"still-ok"

    q_closed = queue_factory(SpscQueue, capacity=4, slot_size=16)
    with pytest.raises(RuntimeError, match="closed"):
        with q_closed.claim_put(4) as dst:
            dst[:4] = b"late"
            q_closed.close()
    assert q_closed.qsize() == 0


def test_put_many_cannot_publish_over_a_claim_acquired_by_its_iterator(
    spsc_queue_cls: type[SpscQueue] | type[FixedSpscQueue],
    queue_factory: Any,
) -> None:
    q = queue_factory(spsc_queue_cls, capacity=4, slot_size=1)
    claim = None

    def records_before_yield() -> Any:
        nonlocal claim
        claim = q.claim_put(1, block=False)
        yield b"A"

    try:
        with pytest.raises(RuntimeError, match="claim_put"):
            q.put_many(records_before_yield(), block=False)
        with pytest.raises(std_queue.Empty):
            q.get_nowait()
    finally:
        if claim is not None:
            claim.abort()
            claim = None

    def records_after_yield() -> Any:
        nonlocal claim
        yield b"A"
        claim = q.claim_put(1, block=False)
        yield b"B"

    try:
        with pytest.raises(RuntimeError, match="claim_put"):
            q.put_many(records_after_yield(), block=False)
        with pytest.raises(std_queue.Empty):
            q.get_nowait()
    finally:
        if claim is not None:
            claim.abort()

    q.put_nowait(b"B")
    assert q.get_nowait() == b"B"


# ---------------------------------------------------------------------------
# 8. ObjectQueue out-of-band buffers, _pending_raw lookahead, corrupt headers
# ---------------------------------------------------------------------------


def test_object_queue_pure_objects_and_oob_pickle_buffers(
    object_queue_spsc: bool,
    queue_factory: Any,
) -> None:
    oq = queue_factory(ObjectQueue, capacity=8, slot_size=4096, spsc=object_queue_spsc)

    # Pure Python objects (unframed protocol-5 path)
    payload = {"a": [1, 2, 3], "task": SampleTask(7, ["fast"], 9.25)}
    oq.put(payload)
    assert oq.get() == payload

    # Multiple PEP 574 out-of-band PickleBuffers (mutable, typed array, empty, readonly bytes)
    raw_a = bytearray(b"alpha" * 100)
    raw_b = array.array("Q", range(32))
    raw_empty = bytearray()
    raw_ro = b"readonly-oob"
    oq.put(
        {
            "meta": "oob",
            "buf_a": pickle.PickleBuffer(raw_a),
            "buf_b": pickle.PickleBuffer(raw_b),
            "buf_empty": pickle.PickleBuffer(raw_empty),
            "buf_ro": pickle.PickleBuffer(raw_ro),
        }
    )
    # Mutate producer buffer immediately after put() to prove slot isolation
    raw_a[:5] = b"MUTAT"
    got = oq.get()

    # Overwrite all slots to prove returned buffers do not alias shared memory
    for _ in range(8):
        oq.put(b"overwrite" * 100)
        _ = oq.get()

    assert got["meta"] == "oob"
    mv_a = memoryview(got["buf_a"])
    assert mv_a.readonly is False
    assert bytes(mv_a) == b"alpha" * 100
    assert bytes(memoryview(got["buf_b"])) == raw_b.tobytes()
    assert bytes(memoryview(got["buf_empty"])) == b""
    mv_ro = memoryview(got["buf_ro"])
    assert isinstance(got["buf_ro"], memoryview)
    assert mv_ro.readonly is True
    assert bytes(mv_ro) == raw_ro
    mv_a.release()
    mv_ro.release()

    # Non-contiguous PickleBuffer cannot be pickled by CPython (even in-band); verify clean
    # PicklingError propagation, release of earlier captured OOB views, and empty queue state.
    raw_ok = bytearray(b"1234")
    base_strided = memoryview(bytearray(b"0a1b2c3d"))
    strided = base_strided[::2]
    pb_ok = pickle.PickleBuffer(raw_ok)
    pb_strided = pickle.PickleBuffer(strided)
    try:
        with pytest.raises(pickle.PicklingError):
            oq.put({"ok": pb_ok, "strided": pb_strided})
    finally:
        pb_ok.release()
        pb_strided.release()
        strided.release()
        base_strided.release()
    raw_ok.extend(b"56")
    assert oq.empty()

    # Batch put_many / get_many
    items = [{"i": i} for i in range(4)]
    assert oq.put_many(items) == 4
    assert oq.get_many(4) == items

    with pytest.raises(std_queue.Empty):
        oq.get_nowait()


@pytest.mark.parametrize("bad_index", (0, 1, 2))
def test_object_queue_decode_failure_preserves_valid_neighbors(
    object_queue_spsc: bool,
    bad_index: int,
    queue_factory: Any,
) -> None:
    oq = queue_factory(ObjectQueue, capacity=4, slot_size=512, spsc=object_queue_spsc)
    sent: list[Any] = ["first", "last"]
    sent.insert(bad_index, VersionedRecord())
    oq.put_many(sent)

    received: list[Any] = []
    with patch.object(VersionedRecord, "readable_version", 1):
        with pytest.raises(ValueError, match="unsupported record version"):
            for _ in sent:
                received.extend(oq.get_many(3, block=False))

    for _ in sent:
        try:
            received.append(oq.get_nowait())
        except std_queue.Empty:
            break

    assert [r for r in received if isinstance(r, str)] == ["first", "last"]
    with pytest.raises(std_queue.Empty):
        oq.get_nowait()


def test_object_queue_pending_raw_lookahead_preservation(
    object_queue_spsc: bool,
    queue_factory: Any,
) -> None:
    oq = queue_factory(ObjectQueue, capacity=4, slot_size=512, spsc=object_queue_spsc)

    # Empty/timeout get leaves _pending_raw unset
    with pytest.raises(std_queue.Empty):
        oq.get_nowait()
    with pytest.raises(std_queue.Empty):
        oq.get(timeout=0.005)
    assert oq._pending_raw is None

    # Failure on item 1 during get_many preserves item 1 in _pending_raw and item 2 in ring
    oq.put_many(["first", VersionedRecord(), "last"])
    with patch.object(VersionedRecord, "readable_version", 1):
        prefix = oq.get_many(3, block=False)
    assert prefix == ["first"]
    assert oq._pending_raw is not None
    assert oq.qsize() == 2
    assert oq.empty() is False

    # Argument validation errors do NOT drop _pending_raw
    with pytest.raises(ValueError, match="max_messages must be greater than 0"):
        oq.get_many(0)
    with pytest.raises(ValueError, match="timeout"):
        oq.get(timeout=-1.0)
    with pytest.raises(ValueError, match="timeout"):
        oq.get_many(1, timeout=float("nan"))
    assert oq._pending_raw is not None
    assert oq.qsize() == 2

    # Once decodable again, _pending_raw is yielded first, followed by ring contents
    recovered = oq.get_many(2, block=False)
    assert isinstance(recovered[0], VersionedRecord)
    assert recovered[1] == "last"
    assert oq._pending_raw is None
    assert oq.empty() is True
    assert oq.qsize() == 0

    # _pending_raw also survives close() and is drained before RuntimeError("queue is closed")
    oq.put_many(["head", VersionedRecord()])
    with patch.object(VersionedRecord, "readable_version", 1):
        assert oq.get_many(2, block=False) == ["head"]
    oq.close()
    assert oq.closed is True
    assert oq.qsize() == 1
    assert oq.empty() is False
    item = oq.get(block=False)
    assert isinstance(item, VersionedRecord)
    assert oq._pending_raw is None
    assert oq.empty() is True
    with pytest.raises(RuntimeError, match="queue is closed"):
        oq.get(block=False)


def _corrupt_oob_frames() -> list[tuple[str, bytes]]:
    raw = bytearray(b"hello-oob")
    data, bufs = _dump_parts({"b": pickle.PickleBuffer(raw)})
    try:
        valid = bytes(_pack_frame(data, bufs))
    finally:
        for b in bufs:
            b.release()

    # Frame layout: [tag:u8][n:u64][len0:u64][len1:u64][pickle_bytes...][buf_bytes...]
    bad_len_plus_1 = bytearray(valid)
    struct.pack_into("<Q", bad_len_plus_1, 17, len(raw) + 1)

    bad_len_highbit = bytearray(valid)
    struct.pack_into("<Q", bad_len_highbit, 17, 1 << 63)

    bad_len_u64max = bytearray(valid)
    struct.pack_into("<Q", bad_len_u64max, 17, (1 << 64) - 1)

    bad_len_short = bytearray(valid)
    struct.pack_into("<Q", bad_len_short, 17, len(raw) - 1)

    bad_pickle_bytes = bytearray(valid)
    bad_pickle_bytes[25 : 25 + len(data)] = b"\xff" * len(data)

    return [
        ("empty_payload", b""),
        ("truncated_header_1", bytes([_OOB_FRAME_TAG])),
        ("truncated_header_8", bytes([_OOB_FRAME_TAG]) + b"\x00" * 7),
        ("truncated_table_9", bytes([_OOB_FRAME_TAG]) + struct.pack("<Q", 0)),
        ("truncated_table_16", bytes([_OOB_FRAME_TAG]) + struct.pack("<Q", 0) + b"\x00" * 7),
        ("overflow_n_2pow63", bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", 1 << 63, 1)),
        ("overflow_n_2pow63_minus_1", bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", (1 << 63) - 1, 1)),
        ("overflow_n_u64max", bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", (1 << 64) - 1, 1)),
        ("mismatched_table_n2", bytes([_OOB_FRAME_TAG]) + struct.pack("<QQQ", 2, 1, 1)),
        ("zero_pickle_len", bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", 0, 0) + b"x"),
        ("truncated_pickle_stream", bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", 0, 5) + b"abcd"),
        ("overflow_pickle_len_u64max", bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", 0, (1 << 64) - 1) + b"abcd"),
        ("truncated_oob_len_plus1", bytes(bad_len_plus_1)),
        ("overflow_oob_len_2pow63", bytes(bad_len_highbit)),
        ("overflow_oob_len_u64max", bytes(bad_len_u64max)),
        ("truncated_oob_slice", valid[:-1]),
        ("mismatched_short_oob_len", bytes(bad_len_short)),
        ("trailing_garbage_byte", valid + b"\x00"),
        ("corrupt_pickle_inside_oob", bytes(bad_pickle_bytes)),
    ]


_CORRUPT_OOB_CASES = _corrupt_oob_frames()


@pytest.mark.parametrize(
    ("case_name", "frame"),
    _CORRUPT_OOB_CASES,
    ids=[name for name, _ in _CORRUPT_OOB_CASES],
)
def test_corrupt_loads_from_buffer_raises_unpickling_error(case_name: str, frame: bytes) -> None:
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(frame)

    mv = memoryview(frame)
    try:
        with pytest.raises(pickle.UnpicklingError):
            _loads_from_buffer(mv)
    finally:
        mv.release()


@pytest.mark.parametrize(
    "frame",
    [
        b"",
        bytes([_OOB_FRAME_TAG]) + b"\x00" * 4,
        bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", 1 << 63, 1),
        bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", (1 << 64) - 1, 1),
        bytes([_OOB_FRAME_TAG]) + struct.pack("<QQQ", 2, 1, 1),
        bytes([_OOB_FRAME_TAG]) + struct.pack("<QQ", 0, 0) + b"x",
    ],
    ids=("empty", "trunc_hdr", "n_2pow63", "n_u64max", "n_mismatch", "zero_pickle"),
)
def test_object_queue_corrupt_frame_raises_unpickling_error_and_preserves_neighbors(
    object_queue_spsc: bool,
    frame: bytes,
    queue_factory: Any,
) -> None:
    oq = queue_factory(ObjectQueue, capacity=4, slot_size=512, spsc=object_queue_spsc)
    oq.put("before")
    oq._queue.put(frame)
    oq.put("after")

    assert oq.get_many(3, block=False) == ["before"]
    with pytest.raises(pickle.UnpicklingError):
        oq.get_nowait()
    assert oq.get_nowait() == "after"
    assert oq.empty() is True
