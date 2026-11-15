"""CPython FFI, PEP 688 buffer protocol, re-entrancy, and lifetime safety tests."""

from __future__ import annotations

import array
from collections.abc import Callable, Iterator
import functools
import gc
import inspect
import os
import pickle
import queue as std_queue
import signal
import sys
import threading
import time
import tracemalloc
from typing import Any
import weakref

import pytest

from fast_multiprocessing import (
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SlotReadView,
    SlotWriteView,
    SpscQueue,
)

INLINE_PAYLOAD_SIZE = 64
DETACHED_PAYLOAD_SIZE = 65_537
LEAK_ITERATIONS = 2_000
WARMUP_ITERATIONS = 64


class _TrackedObjectQueue(ObjectQueue):
    """Weakref- and dict-capable ObjectQueue subclass for lifetime/cycle tests."""


class _CycleNode:
    """Weakref-capable object for constructing arbitrary reference cycles."""

    def __init__(self, label: str = "node") -> None:
        self.label = label
        self.peer: Any = None
        self.extra: Any = None
        self.callback: Callable[[], Any] | None = None


class _PayloadBox:
    """Weakref-capable picklable payload for ObjectQueue round-trip tests."""

    def __init__(self, value: int) -> None:
        self.value = value


if sys.version_info >= (3, 12):
    import collections.abc

    class _CustomBuffer:
        """Python 3.12+ __buffer__ wrapper around a backing bytearray or callback."""

        def __init__(
            self,
            data: bytes | bytearray,
            *,
            on_buffer: Callable[[], memoryview] | None = None,
        ) -> None:
            self._backing = bytearray(data)
            self._on_buffer = on_buffer
            self.peer: Any = None
            self.callback: Callable[[], Any] | None = None

        def __buffer__(self, flags: int, /) -> memoryview:
            if self._on_buffer is not None:
                return self._on_buffer()
            return memoryview(self._backing)

    class _RaisingBuffer:
        """Custom __buffer__ exporter that raises a configured exception."""

        def __init__(self, exc_factory: Callable[[], BaseException]) -> None:
            self._exc_factory = exc_factory
            self.calls = 0

        def __buffer__(self, flags: int, /) -> memoryview:
            self.calls += 1
            raise self._exc_factory()


def _payload_of(size: int, fill: int = 0x5A) -> bytes:
    return bytes([fill]) * size


def _measure_tracemalloc_delta(
    warmup: Callable[[], None],
    measured: Callable[[], None],
) -> int:
    """Measure net Python heap delta across `measured()` after warming up caches."""
    gc.collect()
    tracemalloc.start()
    try:
        warmup()
        gc.collect()
        baseline, _ = tracemalloc.get_traced_memory()
        measured()
        gc.collect()
        after, _ = tracemalloc.get_traced_memory()
        return after - baseline
    finally:
        tracemalloc.stop()


def _assert_zero_leaked_weakrefs(refs: list[weakref.ref[Any]]) -> None:
    gc.collect()
    alive = sum(1 for r in refs if r() is not None)
    assert alive == 0, f"expected 0 leaked weakrefs, found {alive}"


def _track_object_queue_shm(shm_cleanup: Any, oq: ObjectQueue) -> None:
    """Register only the shm name string so `shm_cleanup` holds no strong ref to `oq`."""
    try:
        name = oq._queue.__reduce__()[1][0]
    except Exception:
        return
    if isinstance(name, str) and name.startswith("/"):
        shm_cleanup.track(name)


# ---------------------------------------------------------------------------
# 1. Python 3.12+ __buffer__ protocol & SlotReadView / SlotWriteView lifetimes
# ---------------------------------------------------------------------------


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_slot_read_view_implements_buffer_abc_and_dunder_buffer(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    assert issubclass(SlotReadView, collections.abc.Buffer)

    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    other = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"ABCDEFGH")
    other.put(b"12345678")

    rview = q.claim_get(block=False)
    assert isinstance(rview, collections.abc.Buffer)
    assert len(rview) == rview.nbytes == 8

    # Direct PEP 688 __buffer__ / __release_buffer__ export and read-only enforcement.
    rmv = rview.__buffer__(inspect.BufferFlags.SIMPLE)
    try:
        assert isinstance(rmv, memoryview)
        assert rmv.readonly is True
        assert rmv.ndim == 1
        assert rmv.format == "B"
        assert rmv.c_contiguous is True
        assert bytes(rmv) == b"ABCDEFGH"
        with pytest.raises(TypeError):
            rmv[0] = 0x41  # type: ignore[index]
    finally:
        rview.__release_buffer__(rmv)

    with pytest.raises(BufferError, match="not writable"):
        rview.__buffer__(inspect.BufferFlags.WRITABLE)
    with pytest.raises(ValueError, match="writable"):
        other.get_into(rview, block=False)
    assert other.get_nowait() == b"12345678"

    rview.release()
    assert q.empty()


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_slot_write_view_implements_buffer_abc_and_dunder_buffer(
    queue_factory: Callable[..., Any],
    spsc_queue_cls: type[SpscQueue | FixedSpscQueue],
) -> None:
    assert issubclass(SlotWriteView, collections.abc.Buffer)

    sq = queue_factory(spsc_queue_cls, capacity=4, slot_size=8)
    wview = sq.claim_put(8, block=False)
    assert isinstance(wview, collections.abc.Buffer)

    wmv = wview.__buffer__(inspect.BufferFlags.WRITABLE)
    try:
        assert isinstance(wmv, memoryview)
        assert wmv.readonly is False
        assert wmv.c_contiguous is True
        assert len(wmv) == len(wview) == 8
        wmv[:] = b"12345678"
    finally:
        wview.__release_buffer__(wmv)

    wview.__exit__(None, None, None)
    assert sq.get_nowait() == b"12345678"


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_zero_byte_slot_views_export_empty_buffers(
    queue_factory: Callable[..., Any],
    variable_queue_cls: type[Queue | SpscQueue],
) -> None:
    q = queue_factory(variable_queue_cls, capacity=4, slot_size=16)
    q.put(b"")
    rview = q.claim_get(block=False)
    assert isinstance(rview, collections.abc.Buffer)
    mv = memoryview(rview)
    assert len(mv) == 0
    assert mv.readonly is True
    assert bytes(mv) == b""
    mv.release()
    rview.release()
    assert q.empty()

    if isinstance(q, SpscQueue):
        wview = q.claim_put(0, block=False)
        wmv = memoryview(wview)
        assert len(wmv) == 0
        assert wmv.readonly is False
        wmv.release()
        wview.__exit__(None, None, None)
        assert q.get_nowait() == b""


def test_slot_read_view_released_and_double_enter_errors(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"abcdefgh")
    rview = q.claim_get(block=False)

    with rview as mv:
        assert bytes(mv) == b"abcdefgh"
        with pytest.raises(RuntimeError, match="already entered"):
            rview.__enter__()

    with pytest.raises(ValueError):
        _ = mv[0]
    with pytest.raises(BufferError, match="closed"):
        memoryview(rview)
    with pytest.raises(RuntimeError, match="closed"):
        rview.__enter__()
    rview.release()  # idempotent
    assert q.empty()

    # Release prior to __enter__ closes the view cleanly too.
    q.put(b"ijklmnop")
    rview2 = q.claim_get(block=False)
    rview2.release()
    with pytest.raises(BufferError, match="closed"):
        memoryview(rview2)
    with pytest.raises(RuntimeError, match="closed"):
        rview2.__enter__()
    assert q.empty()


def test_held_memoryview_keeps_slot_read_view_backing_safe(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=2, slot_size=8)
    q.put(b"slot-000")
    q.put(b"slot-001")

    rview = q.claim_get(block=False)
    mv = memoryview(rview)

    # Attempting to release while a memoryview export is active must raise BufferError
    # and transition the view to closing (`release_on_zero_exports=True`).
    with pytest.raises(BufferError, match="exported buffer views remain open"):
        rview.release()
    with pytest.raises(BufferError, match="closed"):
        memoryview(rview)
    with pytest.raises(RuntimeError, match="closed"):
        rview.__enter__()

    # Dropping the Python wrapper must not invalidate the held memoryview or free the slot.
    del rview
    gc.collect()
    assert bytes(mv) == b"slot-000"

    if native_queue_cls in (Queue, FixedQueue):
        # Capacity is 2: slot 0 is pinned by `mv` and slot 1 holds unread `slot-001`,
        # so producers hit `Full` and cannot overwrite `mv`'s backing memory even after
        # another consumer drains `slot-001` (FIFO `enqueue_pos == 2` targets pinned slot 0).
        assert not q.full()
        with pytest.raises(std_queue.Full):
            q.put_nowait(b"slot-002")
        assert q.get_nowait() == b"slot-001"
        with pytest.raises(std_queue.Full):
            q.put_nowait(b"slot-002")
        assert bytes(mv) == b"slot-000"
    else:
        assert q.full()
        with pytest.raises(std_queue.Full):
            q.put_nowait(b"slot-002")
        with pytest.raises(RuntimeError, match="claim_get"):
            q.get_nowait()

    mv.release()
    del mv
    gc.collect()

    # Once the last export releases, the slot is returned to producers cleanly.
    q.put_nowait(b"slot-003")
    if native_queue_cls in (Queue, FixedQueue):
        assert q.get_nowait() == b"slot-003"
    else:
        assert q.get_many(2, block=False) == [b"slot-001", b"slot-003"]
    assert q.empty()

    if native_queue_cls in (Queue, FixedQueue):
        # With capacity=4, pinning slot 0 leaves slots 2..3 writable before hitting pinned slot 0.
        q4 = queue_factory(native_queue_cls, capacity=4, slot_size=8)
        q4.put(b"slot-000")
        q4.put(b"slot-001")
        rview4 = q4.claim_get(block=False)
        mv4 = memoryview(rview4)
        del rview4
        gc.collect()
        q4.put_nowait(b"slot-002")
        q4.put_nowait(b"slot-003")
        with pytest.raises(std_queue.Full):
            q4.put_nowait(b"slot-004")
        assert bytes(mv4) == b"slot-000"
        mv4.release()
        del mv4
        gc.collect()
        q4.put_nowait(b"slot-004")
        assert q4.get_many(4, block=False) == [
            b"slot-001",
            b"slot-002",
            b"slot-003",
            b"slot-004",
        ]
        assert q4.empty()


def test_entered_slot_read_view_with_external_memoryview_defers_release(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=2, slot_size=8)
    q.put(b"ext-view")
    rview = q.claim_get(block=False)
    ext_mv = memoryview(rview)

    with pytest.raises(BufferError, match="exported buffer views remain open"):
        with rview as inner_mv:
            assert bytes(inner_mv) == b"ext-view"

    with pytest.raises(ValueError):
        _ = inner_mv[0]
    assert bytes(ext_mv) == b"ext-view"
    ext_mv.release()
    assert q.empty()


def test_slot_write_view_held_memoryview_defers_drop_and_prevents_publish(
    queue_factory: Callable[..., Any],
    spsc_queue_cls: type[SpscQueue | FixedSpscQueue],
) -> None:
    q = queue_factory(spsc_queue_cls, capacity=2, slot_size=8)

    # 1. Direct memoryview(wview) without __enter__, then deleting wview while mv is held.
    wview = q.claim_put(8, block=False)
    wmv = memoryview(wview)
    wmv[:] = b"DEFERRED"
    del wview
    gc.collect()
    with pytest.raises(RuntimeError, match="claim_put"):
        q.put_nowait(b"blocked!")
    assert q.empty()
    wmv.release()
    del wmv
    gc.collect()
    assert q.empty()
    q.put_nowait(b"clean-01")
    assert q.get_nowait() == b"clean-01"

    # 2. Normal exit with a second exported memoryview raises BufferError and aborts publish.
    wview2 = q.claim_put(8, block=False)
    ext = memoryview(wview2)
    with pytest.raises(BufferError, match="exported buffer views remain open"):
        with wview2 as inner:
            inner[:] = b"UNSAFE!!"
            with pytest.raises(RuntimeError, match="already entered"):
                wview2.__enter__()
    with pytest.raises(ValueError):
        _ = inner[0]
    with pytest.raises(BufferError, match="closed"):
        memoryview(wview2)
    with pytest.raises(RuntimeError, match="closed"):
        wview2.commit(8)
    with pytest.raises(RuntimeError, match="closed"):
        wview2.__enter__()
    assert bytes(ext) == b"UNSAFE!!"
    assert q.empty()
    with pytest.raises(RuntimeError, match="claim_put"):
        q.put_nowait(b"locked!!")
    ext.release()
    assert q.empty()

    # 3. Exception inside `with` while external memoryview is held preserves the user exception.
    wview3 = q.claim_put(8, block=False)
    ext3 = memoryview(wview3)
    with pytest.raises(KeyError, match="user-boom"):
        with wview3 as inner3:
            inner3[:] = b"EXC-PATH"
            raise KeyError("user-boom")
    assert bytes(ext3) == b"EXC-PATH"
    with pytest.raises(RuntimeError, match="claim_put"):
        q.put_nowait(b"locked!!")
    ext3.release()
    assert q.empty()
    q.put_nowait(b"ok-final")
    assert q.get_nowait() == b"ok-final"


@pytest.mark.fork
@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_slot_views_fork_owner_pid_rejects_child_access(
    queue_factory: Callable[..., Any],
    spsc_queue_cls: type[SpscQueue | FixedSpscQueue],
) -> None:
    q = queue_factory(spsc_queue_cls, capacity=4, slot_size=8)
    q.put(b"parent-r")
    rview = q.claim_get(block=False)
    wview = q.claim_put(8, block=False)

    pid = os.fork()
    if pid == 0:
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        signal.alarm(5)
        try:
            for action in (
                lambda: memoryview(rview),
                rview.__enter__,
                rview.release,
                lambda: memoryview(wview),
                wview.__enter__,
                lambda: wview.commit(8),
                lambda: wview.__exit__(None, None, None),
            ):
                try:
                    action()
                except RuntimeError as exc:
                    if "forked child process" not in str(exc):
                        os._exit(2)
                else:
                    os._exit(3)
            wview.abort()  # no-op in child
            del rview, wview
            os._exit(0)
        except BaseException:
            os._exit(4)

    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0

    try:
        # Parent's views must still be completely intact and usable.
        with rview as rmv:
            assert bytes(rmv) == b"parent-r"
        with wview as wmv:
            wmv[:] = b"parent-w"
        assert q.get_nowait() == b"parent-w"
    finally:
        try:
            rview.release()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# 2. Negative buffer protocol tests
# ---------------------------------------------------------------------------


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_negative_custom_buffer_raising_mid_export(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"sentinel")

    for exc_cls in (BufferError, RuntimeError, ValueError):
        bad = _RaisingBuffer(functools.partial(exc_cls, "boom-export"))
        with pytest.raises(exc_cls, match="boom-export"):
            q.put(bad, block=False)
        with pytest.raises(exc_cls, match="boom-export"):
            q.get_into(bad, block=False)
        with pytest.raises(exc_cls, match="boom-export"):
            q.put_batch(bad, block=False)
        with pytest.raises(exc_cls, match="boom-export"):
            q.get_batch_into(bad, block=False)
        with pytest.raises(exc_cls, match="boom-export"):
            q.get_batch_into(bytearray(8), 1, lengths=bad, block=False)
        with pytest.raises(exc_cls, match="boom-export"):
            q.put_many([b"00000000", bad], block=False)

    # First call fails while classification probe succeeds -> clean TypeError, no side effects.
    flaky_calls = 0

    def flaky_export() -> memoryview:
        nonlocal flaky_calls
        flaky_calls += 1
        if flaky_calls % 2 == 1:
            raise BufferError("transient")
        return memoryview(b"00000000")

    flaky = _CustomBuffer(b"", on_buffer=flaky_export)
    with pytest.raises(TypeError, match="bytes-like"):
        q.put(flaky, block=False)

    # Invalid return values from __buffer__.
    released_mv = memoryview(bytearray(8))
    released_mv.release()
    for bad_ret, expected_exc in (
        (lambda: 123, TypeError),
        (lambda: released_mv, ValueError),
        (lambda: memoryview(bytearray(16))[::2], ValueError),
        (lambda: memoryview(b"00000000"), ValueError),
    ):
        with pytest.raises(expected_exc):
            q.get_into(_CustomBuffer(b"", on_buffer=bad_ret), block=False)

    assert q.get_nowait() == b"sentinel"
    assert q.empty()


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_negative_custom_buffer_mutating_mid_export(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=8, slot_size=8)

    # 1. Mutating and growing the list during PreparedManyBatch::prepare across all 4 native queues.
    items: list[object] = []

    def mutate_list() -> memoryview:
        items[2] = ("ABCD" + "EFGH").encode()
        items.extend([b"padding!"] * 128)
        return memoryview(b"mid-0001")

    def clear_list() -> memoryview:
        items.clear()
        return memoryview(b"tail-003")

    items.extend(
        [
            ("head" + "-000").encode(),
            _CustomBuffer(b"", on_buffer=mutate_list),
            b"replaced",
            _CustomBuffer(b"", on_buffer=clear_list),
        ]
    )
    assert q.put_many(items, block=False) == 4
    assert q.get_many(4, block=False) == [b"head-000", b"mid-0001", b"ABCDEFGH", b"tail-003"]

    # 2. Clearing the list early mid-prepare truncates safely without reading freed slots.
    shrinking: list[object] = []
    shrinking.extend(
        [
            b"keep-000",
            _CustomBuffer(b"", on_buffer=lambda: (shrinking.clear(), memoryview(b"keep-001"))[1]),
            b"dropped2",
            b"dropped3",
        ]
    )
    assert q.put_many(shrinking, block=False) == 2
    assert q.get_many(2, block=False) == [b"keep-000", b"keep-001"]

    # 3. Custom __buffer__ closing the queue mid-export must raise closed RuntimeError cleanly.
    def close_and_export() -> memoryview:
        q.close()
        return memoryview(b"01234567")

    closer = _CustomBuffer(b"", on_buffer=close_and_export)
    with pytest.raises(RuntimeError, match="closed") as exc_info:
        q.put_batch(closer, block=False)
    assert getattr(exc_info.value, "sent", None) == 0

    # 4. Custom __buffer__ reading/writing the queue mid-export on another live queue.
    q2 = queue_factory(native_queue_cls, capacity=8, slot_size=8)
    q2.put(b"initial!")

    def read_then_export() -> memoryview:
        assert q2.get_nowait() == b"initial!"
        q2.put(b"injected")
        return memoryview(b"exported")

    reentrant = _CustomBuffer(b"", on_buffer=read_then_export)
    q2.put(reentrant, block=False)
    assert q2.get_many(2, block=False) == [b"injected", b"exported"]


def test_negative_non_contiguous_buffers(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"intact00")

    ro_strided = memoryview(b"0123456789abcdef")[::2]
    rw_strided = memoryview(bytearray(16))[::2]
    grid_strided = memoryview(bytearray(32)).cast("B", shape=(4, 8))[::2]
    rev_grid_strided = memoryview(bytearray(32)).cast("B", shape=(4, 8))[::-1]
    lens_strided = memoryview(bytearray(32)).cast("Q")[::2]

    for view in (ro_strided, rw_strided, grid_strided, rev_grid_strided):
        with pytest.raises(ValueError, match="C-contiguous"):
            q.put(view, block=False)
        with pytest.raises(ValueError, match="C-contiguous"):
            q.put_many([view], block=False)
        with pytest.raises(ValueError, match="C-contiguous"):
            q.put_batch(view, block=False)

    with pytest.raises(ValueError, match="writable"):
        q.get_into(ro_strided, block=False)
    with pytest.raises(ValueError, match="writable"):
        q.get_batch_into(ro_strided, block=False)

    for view in (rw_strided, grid_strided, rev_grid_strided):
        with pytest.raises(ValueError, match="C-contiguous"):
            q.get_into(view, block=False)
        with pytest.raises(ValueError, match="C-contiguous"):
            q.get_batch_into(view, block=False)

    with pytest.raises(ValueError, match="C-contiguous"):
        q.get_batch_into(bytearray(8), 1, lengths=lens_strided, block=False)

    assert q.get_nowait() == b"intact00"


def test_negative_multidimensional_lengths_buffer(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"12345678")

    # Multi-dimensional `lengths` buffer is always rejected.
    for bad_lens in (
        memoryview(bytearray(16)).cast("B", shape=(2, 8)),
        memoryview(bytearray(16)).cast("Q", shape=(1, 2)),
    ):
        with pytest.raises(ValueError, match="one-dimensional"):
            q.get_batch_into(bytearray(8), 1, lengths=bad_lens, block=False)
    assert q.get_nowait() == b"12345678"


def test_negative_multidimensional_fixed_queue_batch(
    queue_factory: Callable[..., Any],
    fixed_queue_cls: type[FixedQueue | FixedSpscQueue],
) -> None:
    fq = queue_factory(fixed_queue_cls, capacity=4, slot_size=4)
    fq.put(b"ABCD")
    view_2x2 = memoryview(bytearray(4)).cast("B", shape=(2, 2))
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.put_batch(view_2x2, block=False)
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.get_batch_into(view_2x2, block=False)
    assert fq.get_nowait() == b"ABCD"


def test_negative_multidimensional_variable_queue_batch(
    queue_factory: Callable[..., Any],
    variable_queue_cls: type[Queue | SpscQueue],
) -> None:
    vq = queue_factory(variable_queue_cls, capacity=4, slot_size=4)
    view_2x8 = memoryview(bytearray(16)).cast("B", shape=(2, 8))
    with pytest.raises(ValueError, match="exceeds slot_size"):
        vq.put_batch(view_2x8, block=False)

    view_2x2 = memoryview(bytearray(4)).cast("B", shape=(2, 2))
    vq.put(b"ABCD")
    with pytest.raises(ValueError, match="exceeds stride"):
        vq.get_batch_into(view_2x2, block=False)
    assert vq.get_nowait() == b"ABCD"


def test_negative_wrong_itemsize_lengths_and_non_buffer_objects(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"12345678")

    wrong_lengths = (
        array.array("i", [0, 0]),
        array.array("I", [0, 0]),
        array.array("q", [0, 0]),
        memoryview(bytearray(16)).cast("d"),
        bytearray(16),
    )
    for bad_lens in wrong_lengths:
        with pytest.raises(ValueError, match="native uint64 format"):
            q.get_batch_into(bytearray(8), 1, lengths=bad_lens, block=False)
    assert q.get_nowait() == b"12345678"

    # Non-buffer objects fail with TypeError across every buffer-accepting parameter.
    for non_buf in (None, 123, "abc", [1, 2], (b"1234" for _ in range(1))):
        with pytest.raises(TypeError):
            q.put(non_buf, block=False)
        with pytest.raises(TypeError):
            q.get_into(non_buf, block=False)
        with pytest.raises(TypeError):
            q.put_batch(non_buf, block=False)
        with pytest.raises(TypeError):
            q.get_batch_into(non_buf, 1, block=False)
        if non_buf is not None:
            with pytest.raises(TypeError):
                q.get_batch_into(bytearray(8), 1, lengths=non_buf, block=False)


def test_negative_wrong_itemsize_fixed_queue_batch(
    queue_factory: Callable[..., Any],
    fixed_queue_cls: type[FixedQueue | FixedSpscQueue],
) -> None:
    fq = queue_factory(fixed_queue_cls, capacity=4, slot_size=4)
    arr_i = array.array("i", [1, 2, 3])  # 12 bytes
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.put(arr_i, block=False)
    mv_2d_d = memoryview(bytearray(16)).cast("d", shape=(2, 1))
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.put_batch(mv_2d_d, block=False)
    with pytest.raises(ValueError, match="must equal record_size"):
        fq.get_batch_into(mv_2d_d, block=False)


def test_negative_readonly_buffers_for_write_paths(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q.put(b"preserve")

    ro_targets = (
        bytes(8),
        memoryview(b"01234567"),
        memoryview(bytearray(8)).toreadonly(),
    )
    for target in ro_targets:
        with pytest.raises((BufferError, TypeError, ValueError)):
            q.get_into(target, block=False)
        with pytest.raises((BufferError, TypeError, ValueError)):
            q.get_batch_into(target, 1, block=False)

    ro_lengths = memoryview(bytearray(16)).cast("Q").toreadonly()
    with pytest.raises((BufferError, TypeError, ValueError)):
        q.get_batch_into(bytearray(8), 1, lengths=ro_lengths, block=False)

    assert q.get_nowait() == b"preserve"


# ---------------------------------------------------------------------------
# 3. Iterator re-entrancy (put_many / put_batch)
# ---------------------------------------------------------------------------


def test_put_many_generator_reentrant_put_get_and_nested_put_many(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=8, slot_size=8)
    q.put(b"pre-0000")

    def reentrant_gen() -> Iterator[bytes]:
        assert q.get_nowait() == b"pre-0000"
        yield b"gen-0001"
        q.put(b"inner-02")
        yield b"gen-0003"
        assert q.put_many([b"nested04", b"nested05"], block=False) == 2
        yield b"gen-0006"

    sent = q.put_many(reentrant_gen(), block=False)
    assert sent == 3
    assert q.get_many(6, block=False) == [
        b"inner-02",
        b"nested04",
        b"nested05",
        b"gen-0001",
        b"gen-0003",
        b"gen-0006",
    ]
    assert q.empty()


@pytest.mark.parametrize("spsc", [False, True], ids=["object_mpmc", "object_spsc"])
def test_object_queue_put_many_generator_reentrancy_and_close(
    queue_factory: Callable[..., Any],
    spsc: bool,
) -> None:
    oq = queue_factory(ObjectQueue, capacity=8, slot_size=1024, spsc=spsc)
    oq.put({"pre": 0})

    def reentrant_objs() -> Iterator[dict[str, int]]:
        assert oq.get_nowait() == {"pre": 0}
        yield {"seq": 1}
        oq.put({"inner": 2})
        yield {"seq": 3}

    assert oq.put_many(reentrant_objs(), block=False) == 2
    assert oq.get_many(3, block=False) == [{"inner": 2}, {"seq": 1}, {"seq": 3}]

    def close_empty() -> Iterator[dict[str, int]]:
        oq.close()
        if False:
            yield {}

    with pytest.raises(RuntimeError, match="closed") as exc_info:
        oq.put_many(close_empty(), block=False)
    assert getattr(exc_info.value, "sent", None) == 0


def test_put_many_generator_closing_queue_mid_iteration(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    for yield_items in (True, False):
        q = queue_factory(native_queue_cls, capacity=4, slot_size=8)

        def closer() -> Iterator[bytes]:
            if yield_items:
                yield b"first000"
            q.close()
            if yield_items:
                yield b"second00"

        with pytest.raises(RuntimeError, match="closed") as exc_info:
            q.put_many(closer(), block=False)
        assert getattr(exc_info.value, "sent", None) == 0
        assert q.closed
        assert q.empty()


def test_put_many_generator_resizing_or_raising_unpins_bytearray(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)

    # 1. Attempting to resize a previously yielded bytearray raises BufferError;
    #    on unwind, ReadBuffer is dropped so the bytearray becomes resizable again.
    ba = bytearray(b"abcdabcd")

    def resize_after_yield() -> Iterator[bytearray]:
        yield ba
        ba.extend(b"more")
        yield ba

    with pytest.raises(BufferError, match="cannot be re-sized"):
        q.put_many(resize_after_yield(), block=False)
    ba.extend(b"!")
    assert bytes(ba) == b"abcdabcd!"
    assert q.empty()

    # 2. Raising an arbitrary exception mid-iteration also unpins earlier yielded bytearrays.
    ba2 = bytearray(b"12341234")

    def fail_mid_iter() -> Iterator[bytearray]:
        yield ba2
        raise RuntimeError("mid-iter-failure")

    with pytest.raises(RuntimeError, match="mid-iter-failure"):
        q.put_many(fail_mid_iter(), block=False)
    ba2.clear()
    assert len(ba2) == 0
    assert q.empty()

    # 3. Same-length in-place mutation during iteration keeps pointer valid and avoids UB.
    ba3 = bytearray(b"before00")

    def inplace_mutate() -> Iterator[bytearray]:
        yield ba3
        ba3[:] = b"after000"

    assert q.put_many(inplace_mutate(), block=False) == 1
    assert q.get_nowait() == b"after000"


def test_put_many_generator_spsc_claim_conflict_mid_iteration(
    queue_factory: Callable[..., Any],
    spsc_queue_cls: type[SpscQueue | FixedSpscQueue],
) -> None:
    q = queue_factory(spsc_queue_cls, capacity=4, slot_size=8)
    claim: SlotWriteView | None = None

    def acquire_claim() -> Iterator[bytes]:
        nonlocal claim
        claim = q.claim_put(8, block=False)
        yield b"01234567"

    try:
        with pytest.raises(RuntimeError, match="claim_put"):
            q.put_many(acquire_claim(), block=False)
        assert q.empty()
    finally:
        if claim is not None:
            claim.abort()

    q.put_nowait(b"healthy!")
    assert q.get_nowait() == b"healthy!"


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_put_batch_reentrant_custom_buffer_and_non_buffer_iterator(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q1 = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    with pytest.raises(TypeError):
        q1.put_batch((b"12345678" for _ in range(2)), block=False)

    def close_during_export() -> memoryview:
        q1.close()
        return memoryview(b"AAAABBBBCCCCDDDD")

    with pytest.raises(RuntimeError, match="closed") as exc_info:
        q1.put_batch(_CustomBuffer(b"", on_buffer=close_during_export), block=False)
    assert getattr(exc_info.value, "sent", None) == 0

    q2 = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    q2.put(b"first000")

    def mutate_during_export() -> memoryview:
        assert q2.get_nowait() == b"first000"
        q2.put(b"second00")
        return memoryview(b"third000fourth00")

    assert q2.put_batch(_CustomBuffer(b"", on_buffer=mutate_during_export), block=False) == 2
    assert q2.get_many(3, block=False) == [b"second00", b"third000", b"fourth00"]


# ---------------------------------------------------------------------------
# 4. Concurrent bytearray resize during GIL release
# ---------------------------------------------------------------------------


def test_concurrent_bytearray_resize_pinned_during_gil_released_put(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=2, slot_size=8)
    q.put(b"fill-000")
    q.put(b"fill-001")

    ba = bytearray(b"payload2")
    started = threading.Event()
    worker_errors: list[BaseException] = []

    def putter() -> None:
        started.set()
        try:
            q.put(ba, block=True, timeout=2.0)
        except BaseException as exc:
            worker_errors.append(exc)

    thread = threading.Thread(target=putter, daemon=True)
    thread.start()
    assert started.wait(timeout=2.0)
    # Give worker thread a moment to acquire Py_buffer and park in wait_blocking.
    time.sleep(0.03)

    try:
        with pytest.raises(BufferError, match="Existing exports of data: object cannot be re-sized"):
            ba.append(0x58)
        with pytest.raises(BufferError, match="Existing exports of data: object cannot be re-sized"):
            ba.clear()
    finally:
        assert q.get(timeout=2.0) == b"fill-000"
        thread.join(timeout=2.0)

    assert not thread.is_alive()
    assert not worker_errors
    assert q.get(timeout=2.0) == b"fill-001"
    assert q.get(timeout=2.0) == b"payload2"
    ba.append(0x21)
    assert bytes(ba) == b"payload2!"


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_concurrent_custom_buffer_resize_pinned_during_gil_released_put(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=2, slot_size=8)
    q.put(b"fill-000")
    q.put(b"fill-001")

    ba = bytearray(b"custom02")
    exported = threading.Event()
    worker_errors: list[BaseException] = []

    def on_buf() -> memoryview:
        exported.set()
        return memoryview(ba)

    custom = _CustomBuffer(b"", on_buffer=on_buf)

    def putter() -> None:
        try:
            q.put(custom, block=True, timeout=2.0)
        except BaseException as exc:
            worker_errors.append(exc)

    thread = threading.Thread(target=putter, daemon=True)
    thread.start()
    assert exported.wait(timeout=2.0)
    time.sleep(0.02)

    try:
        with pytest.raises(BufferError, match="Existing exports of data: object cannot be re-sized"):
            ba.extend(b"tail")
    finally:
        assert q.get(timeout=2.0) == b"fill-000"
        thread.join(timeout=2.0)

    assert not thread.is_alive()
    assert not worker_errors
    assert q.get(timeout=2.0) == b"fill-001"
    assert q.get(timeout=2.0) == b"custom02"
    ba.extend(b"!")
    assert bytes(ba) == b"custom02!"


def test_concurrent_bytearray_resize_pinned_during_gil_released_get_into_and_batch(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    # 1. get_into with raw bytearray
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)
    dst = bytearray(8)
    started = threading.Event()
    worker_errors: list[BaseException] = []

    def getter() -> None:
        started.set()
        try:
            n = q.get_into(dst, block=True, timeout=2.0)
            assert n == 8
        except BaseException as exc:
            worker_errors.append(exc)

    thread = threading.Thread(target=getter, daemon=True)
    thread.start()
    assert started.wait(timeout=2.0)
    time.sleep(0.03)

    try:
        with pytest.raises(BufferError, match="Existing exports of data: object cannot be re-sized"):
            dst.clear()
    finally:
        q.put(b"wake-get")
        thread.join(timeout=2.0)

    assert not thread.is_alive()
    assert not worker_errors
    assert bytes(dst) == b"wake-get"
    dst.append(0x2B)
    assert len(dst) == 9

    # 2. get_batch_into with bytearray data + bytearray-backed uint64 lengths
    batch_dst = bytearray(16)
    lens_backing = bytearray(16)
    lens_view = memoryview(lens_backing).cast("Q")
    batch_started = threading.Event()
    batch_errors: list[BaseException] = []

    def batch_getter() -> None:
        batch_started.set()
        try:
            count = q.get_batch_into(batch_dst, 2, lengths=lens_view, block=True, timeout=2.0)
            assert count >= 1
        except BaseException as exc:
            batch_errors.append(exc)

    bthread = threading.Thread(target=batch_getter, daemon=True)
    bthread.start()
    assert batch_started.wait(timeout=2.0)
    time.sleep(0.03)

    try:
        with pytest.raises(BufferError, match="Existing exports of data: object cannot be re-sized"):
            batch_dst.append(0)
        with pytest.raises(BufferError, match="Existing exports of data: object cannot be re-sized"):
            lens_backing.clear()
    finally:
        q.put_many([b"msg-0001", b"msg-0002"])
        bthread.join(timeout=2.0)

    assert not bthread.is_alive()
    assert not batch_errors
    assert batch_dst[:8] == b"msg-0001"
    batch_dst.append(0)
    lens_view.release()
    lens_backing.clear()
    assert len(lens_backing) == 0


def test_concurrent_bytearray_resize_contention_detached_transfers(
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(Queue, capacity=4, slot_size=70_000)
    shared_ba = bytearray(_payload_of(DETACHED_PAYLOAD_SIZE, 0x3C))
    stop = threading.Event()
    resize_errors: list[str] = []
    unexpected: list[BaseException] = []

    def resizer() -> None:
        while not stop.is_set():
            try:
                shared_ba.append(0xAA)
                shared_ba.pop()
            except BufferError as exc:
                resize_errors.append(str(exc))
            except IndexError:
                pass
            except BaseException as exc:
                unexpected.append(exc)
                return

    resizer_thread = threading.Thread(target=resizer, daemon=True)
    resizer_thread.start()
    try:
        # Use block=True with > 64 KiB payload so every put/get_into/get_batch_into
        # enters the GIL-detached path while `shared_ba` is exported.
        for _ in range(40):
            try:
                q.put(shared_ba, block=True, timeout=1.0)
                _ = q.get_into(shared_ba, block=True, timeout=1.0)
            except ValueError:
                while len(shared_ba) < DETACHED_PAYLOAD_SIZE:
                    shared_ba.append(0x3C)
                if len(shared_ba) > 70_000:
                    del shared_ba[DETACHED_PAYLOAD_SIZE:]
            while not q.empty():
                q.get_nowait()

        batch_ba = bytearray(70_000)
        q.put(shared_ba, block=True, timeout=1.0)
        assert q.get_batch_into(batch_ba, 1, stride=70_000, block=True, timeout=1.0) == 1
    finally:
        stop.set()
        resizer_thread.join(timeout=2.0)

    assert not resizer_thread.is_alive()
    assert not unexpected
    for msg in resize_errors:
        assert "Existing exports of data: object cannot be re-sized" in msg


# ---------------------------------------------------------------------------
# 5. Leak checks (tracemalloc + weakref.ref + gc.collect)
# ---------------------------------------------------------------------------


def test_leak_check_inline_put_get_2000_iters(
    queue_factory: Callable[..., Any],
) -> None:
    for cls in (Queue, SpscQueue):
        q = queue_factory(cls, capacity=8, slot_size=INLINE_PAYLOAD_SIZE)
        rc_before = sys.getrefcount(q)

        def run(iters: int) -> None:
            refs: list[weakref.ref[Any]] = []
            payload = bytearray(_payload_of(INLINE_PAYLOAD_SIZE, 0x11))
            for _ in range(iters):
                mv = memoryview(payload)
                refs.append(weakref.ref(mv))
                q.put(mv)
                mv.release()
                del mv
                assert q.get() == payload
            _assert_zero_leaked_weakrefs(refs)
            refs.clear()

        delta = _measure_tracemalloc_delta(
            lambda: run(WARMUP_ITERATIONS),
            lambda: run(LEAK_ITERATIONS),
        )
        gc.collect()
        assert sys.getrefcount(q) == rc_before
        assert delta < 32 * 1024, f"{cls.__name__} inline tracemalloc delta too high: {delta}B"


def test_leak_check_detached_put_get_2000_iters(
    queue_factory: Callable[..., Any],
) -> None:
    for cls in (Queue, SpscQueue):
        q = queue_factory(cls, capacity=4, slot_size=70_000)
        rc_before = sys.getrefcount(q)
        src = bytearray(_payload_of(DETACHED_PAYLOAD_SIZE, 0x2A))
        dst = bytearray(70_000)

        def run(iters: int) -> None:
            refs: list[weakref.ref[Any]] = []
            for _ in range(iters):
                mv = memoryview(src)
                refs.append(weakref.ref(mv))
                q.put(mv)
                mv.release()
                del mv
                n = q.get_into(dst)
                assert n == DETACHED_PAYLOAD_SIZE
            _assert_zero_leaked_weakrefs(refs)
            refs.clear()

        delta = _measure_tracemalloc_delta(
            lambda: run(WARMUP_ITERATIONS),
            lambda: run(LEAK_ITERATIONS),
        )
        gc.collect()
        assert sys.getrefcount(q) == rc_before
        # Strict bound smaller than a single 65,537B detached buffer.
        assert delta < 64 * 1024, f"{cls.__name__} detached tracemalloc delta too high: {delta}B"


def test_leak_check_zero_copy_claims_commit_and_cancel_2000_iters(
    queue_factory: Callable[..., Any],
) -> None:
    sq = queue_factory(SpscQueue, capacity=4, slot_size=64)
    rc_sq = sys.getrefcount(sq)

    def run_spsc(iters: int) -> None:
        refs: list[weakref.ref[Any]] = []
        for _ in range(iters):
            # 1. Fixed-length commit + claim_get release
            with sq.claim_put(8) as wmv:
                refs.append(weakref.ref(wmv))
                wmv[:] = b"12345678"
            del wmv
            with sq.claim_get() as rmv:
                refs.append(weakref.ref(rmv))
                assert bytes(rmv) == b"12345678"
            del rmv

            # 2. Dynamic commit + direct memoryview(claim) read
            wc = sq.claim_put()
            with wc as wmv2:
                refs.append(weakref.ref(wmv2))
                wmv2[:4] = b"dyn!"
                wc.commit(4)
            del wc, wmv2
            rc = sq.claim_get()
            rmv2 = memoryview(rc)
            refs.append(weakref.ref(rmv2))
            assert bytes(rmv2) == b"dyn!"
            rmv2.release()
            rc.release()
            del rc, rmv2

            # 3. Cancel via abort(), via exception, and via missing commit()
            ca = sq.claim_put(8)
            with ca as cmv:
                refs.append(weakref.ref(cmv))
                cmv[:] = b"aborted!"
                ca.abort()
            del ca, cmv
            try:
                with sq.claim_put(8) as emv:
                    refs.append(weakref.ref(emv))
                    emv[:] = b"except!!"
                    raise RuntimeError("cancel")
            except RuntimeError:
                pass
            del emv
            try:
                with sq.claim_put() as umv:
                    refs.append(weakref.ref(umv))
                    umv[:4] = b"noco"
            except ValueError:
                pass
            del umv

        _assert_zero_leaked_weakrefs(refs)
        refs.clear()

    delta_sq = _measure_tracemalloc_delta(
        lambda: run_spsc(WARMUP_ITERATIONS),
        lambda: run_spsc(LEAK_ITERATIONS),
    )
    gc.collect()
    assert sys.getrefcount(sq) == rc_sq
    assert sq.empty()
    assert delta_sq < 32 * 1024, f"SpscQueue claims tracemalloc delta too high: {delta_sq}B"

    # MPMC Queue claim_get 2,000 iterations
    mq = queue_factory(Queue, capacity=4, slot_size=32)
    rc_mq = sys.getrefcount(mq)

    def run_mpmc(iters: int) -> None:
        refs: list[weakref.ref[Any]] = []
        for _ in range(iters):
            mq.put(b"mpmc-claim")
            with mq.claim_get() as rmv:
                refs.append(weakref.ref(rmv))
                assert bytes(rmv) == b"mpmc-claim"
            del rmv
        _assert_zero_leaked_weakrefs(refs)
        refs.clear()

    delta_mq = _measure_tracemalloc_delta(
        lambda: run_mpmc(WARMUP_ITERATIONS),
        lambda: run_mpmc(LEAK_ITERATIONS),
    )
    gc.collect()
    assert sys.getrefcount(mq) == rc_mq
    assert mq.empty()
    assert delta_mq < 32 * 1024, f"Queue claim_get tracemalloc delta too high: {delta_mq}B"


@pytest.mark.parametrize("spsc", [False, True], ids=["object_mpmc", "object_spsc"])
def test_leak_check_object_queue_roundtrips_2000_iters(
    shm_cleanup: Any,
    spsc: bool,
) -> None:
    oq = _TrackedObjectQueue(capacity=8, slot_size=4096, spsc=spsc)
    _track_object_queue_shm(shm_cleanup, oq)
    rc_before = sys.getrefcount(oq)

    def run(iters: int) -> None:
        refs: list[weakref.ref[Any]] = []
        for i in range(iters):
            box = _PayloadBox(i)
            pb = pickle.PickleBuffer(bytearray(b"oob-" * 16))
            pb_ro = pickle.PickleBuffer(b"ro--" * 16)
            refs.append(weakref.ref(box))
            refs.append(weakref.ref(pb))
            refs.append(weakref.ref(pb_ro))
            oq.put({"box": box, "buf": pb, "ro_buf": pb_ro})
            del pb, pb_ro, box
            got = oq.get()
            assert got["box"].value == i
            assert isinstance(got["buf"], bytearray)
            assert isinstance(got["ro_buf"], memoryview)
            assert got["ro_buf"].readonly is True
            refs.append(weakref.ref(got["box"]))
            refs.append(weakref.ref(got["ro_buf"]))
            del got
        _assert_zero_leaked_weakrefs(refs)
        refs.clear()

    try:
        delta = _measure_tracemalloc_delta(
            lambda: run(WARMUP_ITERATIONS),
            lambda: run(LEAK_ITERATIONS),
        )
        gc.collect()
        assert sys.getrefcount(oq) == rc_before
        assert delta < 64 * 1024, f"ObjectQueue(spsc={spsc}) delta too high: {delta}B"
    finally:
        oq.close()

    # Also verify repeated queue creation/teardown leaks zero TrackedObjectQueue weakrefs.
    q_refs: list[weakref.ref[Any]] = []
    for i in range(200):
        temp_oq = _TrackedObjectQueue(capacity=4, slot_size=256, spsc=spsc)
        q_refs.append(weakref.ref(temp_oq))
        temp_oq.put(i)
        assert temp_oq.get() == i
        temp_oq.close()
        del temp_oq
    _assert_zero_leaked_weakrefs(q_refs)


def test_leak_check_exception_timeout_full_closed_paths_2000_iters(
    queue_factory: Callable[..., Any],
) -> None:
    q_full = queue_factory(Queue, capacity=2, slot_size=16)
    q_full.put(b"a")
    q_full.put(b"b")
    q_empty = queue_factory(SpscQueue, capacity=2, slot_size=16)
    q_closed = queue_factory(Queue, capacity=2, slot_size=16)
    q_closed.close()

    rc_full = sys.getrefcount(q_full)
    rc_empty = sys.getrefcount(q_empty)
    rc_closed = sys.getrefcount(q_closed)

    ro_buf = b"readonly-payload"
    oversized = bytearray(32)
    small_dst = bytearray(4)

    def run(iters: int) -> None:
        refs: list[weakref.ref[Any]] = []
        raw_src = bytearray(b"excess-msg")
        for _ in range(iters):
            mv = memoryview(raw_src)
            refs.append(weakref.ref(mv))
            try:
                q_full.put_nowait(mv)
            except std_queue.Full:
                pass
            try:
                q_full.put(mv, timeout=0.0)
            except std_queue.Full:
                pass
            try:
                q_full.put_many([mv], block=False)
            except std_queue.Full:
                pass
            mv.release()
            del mv

            try:
                q_empty.get_nowait()
            except std_queue.Empty:
                pass
            try:
                q_empty.get(timeout=0.0)
            except std_queue.Empty:
                pass
            try:
                q_empty.get_into(small_dst, block=False)
            except std_queue.Empty:
                pass
            try:
                q_empty.claim_get(block=False)
            except std_queue.Empty:
                pass

            try:
                q_closed.put_nowait(b"x")
            except RuntimeError:
                pass
            try:
                q_closed.get_nowait()
            except RuntimeError:
                pass
            try:
                q_closed.claim_get(block=False)
            except RuntimeError:
                pass

            try:
                q_empty.put_nowait(oversized)
            except ValueError:
                pass
            try:
                q_empty.get_into(ro_buf, block=False)
            except ValueError:
                pass

        _assert_zero_leaked_weakrefs(refs)
        refs.clear()

    delta = _measure_tracemalloc_delta(lambda: run(WARMUP_ITERATIONS), lambda: run(LEAK_ITERATIONS))
    gc.collect()
    assert sys.getrefcount(q_full) == rc_full
    assert sys.getrefcount(q_empty) == rc_empty
    assert sys.getrefcount(q_closed) == rc_closed
    assert delta < 32 * 1024, f"error paths tracemalloc delta too high: {delta}B"


# ---------------------------------------------------------------------------
# 6. GC reference cycle tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("spsc", [False, True], ids=["object_mpmc", "object_spsc"])
def test_gc_cycle_object_queue_custom_objects_and_closures(
    shm_cleanup: Any,
    spsc: bool,
) -> None:
    # Trackable ObjectQueue subclass participating directly in a custom object + closure cycle.
    oq = _TrackedObjectQueue(capacity=4, slot_size=1024, spsc=spsc)
    _track_object_queue_shm(shm_cleanup, oq)

    n1 = _CycleNode("n1")
    n2 = _CycleNode("n2")

    def make_cb(node: _CycleNode, queue_obj: ObjectQueue) -> Callable[[], tuple[Any, Any]]:
        def _cb() -> tuple[Any, Any]:
            return (node, queue_obj)

        return _cb

    cb = make_cb(n1, oq)
    n1.peer = n2
    n2.peer = n1
    n2.callback = cb
    oq.cycle_ref = n1  # type: ignore[attr-defined]

    # Exercise ObjectQueue with cyclic payload & _pending_raw before breaking references.
    cyclic_a = _CycleNode("payload-a")
    cyclic_b = _CycleNode("payload-b")
    cyclic_a.peer = cyclic_b
    cyclic_b.peer = cyclic_a
    oq.put(cyclic_a)
    got_a = oq.get()
    assert got_a.label == "payload-a"
    assert got_a.peer.label == "payload-b"
    assert got_a.peer.peer is got_a
    oq._pending_raw = pickle.dumps({"pending": [1, 2, 3]}, protocol=5)

    refs = [
        weakref.ref(oq),
        weakref.ref(n1),
        weakref.ref(n2),
        weakref.ref(cb),
        weakref.ref(cyclic_a),
        weakref.ref(cyclic_b),
        weakref.ref(got_a),
        weakref.ref(got_a.peer),
    ]
    oq.close()
    del oq, n1, n2, cb, cyclic_a, cyclic_b, got_a
    _assert_zero_leaked_weakrefs(refs)


def test_gc_cycle_slot_read_view_custom_objects_and_closures(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    # 1. SlotReadView + memoryview(claim) inside a cycle of custom objects and closures.
    q = queue_factory(native_queue_cls, capacity=2, slot_size=8)
    q.put(b"cycle-rv")
    rclaim = q.claim_get(block=False)
    rmv = memoryview(rclaim)

    a = _CycleNode("ra")
    b = _CycleNode("rb")

    def make_r_cb(node: _CycleNode, claim: SlotReadView, view: memoryview) -> Callable[[], bytes]:
        def _cb() -> bytes:
            _ = (node, claim)
            return bytes(view)

        return _cb

    rcb = make_r_cb(a, rclaim, rmv)
    a.peer = b
    b.peer = a
    b.callback = rcb

    r_refs = [weakref.ref(a), weakref.ref(b), weakref.ref(rcb), weakref.ref(rmv)]
    del a, b, rcb, rclaim, rmv
    _assert_zero_leaked_weakrefs(r_refs)
    assert q.empty()
    q.put_nowait(b"reused-r")
    assert q.get_nowait() == b"reused-r"

    # 2. Leaked sub-view from `with q.claim_get() as mv:` captured in a cycle.
    q.put(b"sub-read")
    rclaim2 = q.claim_get(block=False)
    sub_r: memoryview | None = None
    saw_read_buf_err = False
    try:
        with rclaim2 as inner_mv:
            sub_r = inner_mv[:4]
    except BufferError:
        saw_read_buf_err = True
    assert saw_read_buf_err
    assert sub_r is not None
    sa = _CycleNode("sa")
    sb = _CycleNode("sb")
    sa.peer = sb
    sb.peer = sa
    scb = lambda: (sa, rclaim2, sub_r)  # noqa: E731
    sb.callback = scb
    sub_refs = [weakref.ref(sa), weakref.ref(sb), weakref.ref(scb), weakref.ref(sub_r)]
    del sa, sb, scb, rclaim2, sub_r, inner_mv
    _assert_zero_leaked_weakrefs(sub_refs)
    assert q.empty()


def test_gc_cycle_slot_write_view_custom_objects_and_closures(
    queue_factory: Callable[..., Any],
    spsc_queue_cls: type[SpscQueue | FixedSpscQueue],
) -> None:
    # SlotWriteView + memoryview(wclaim) and leaked sub-view cycles on SPSC queues.
    sq = queue_factory(spsc_queue_cls, capacity=2, slot_size=8)
    wclaim = sq.claim_put(8, block=False)
    wmv = memoryview(wclaim)
    wmv[:] = b"cycle-wv"
    wa = _CycleNode("wa")
    wb = _CycleNode("wb")
    wa.peer = wb
    wb.peer = wa
    wcb = lambda: (wa, wclaim, wmv)  # noqa: E731
    wb.callback = wcb
    w_refs = [weakref.ref(wa), weakref.ref(wb), weakref.ref(wcb), weakref.ref(wmv)]
    del wa, wb, wcb, wclaim, wmv
    _assert_zero_leaked_weakrefs(w_refs)
    assert sq.empty()
    sq.put_nowait(b"reused-w")
    assert sq.get_nowait() == b"reused-w"

    wclaim2 = sq.claim_put(8, block=False)
    wsub: memoryview | None = None
    saw_write_buf_err = False
    try:
        with wclaim2 as inner_wmv:
            inner_wmv[:] = b"subwrite"
            wsub = inner_wmv[:4]
    except BufferError:
        saw_write_buf_err = True
    assert saw_write_buf_err
    assert wsub is not None
    wsa = _CycleNode("wsa")
    wsb = _CycleNode("wsb")
    wsa.peer = wsb
    wsb.peer = wsa
    wscb = lambda: (wsa, wclaim2, wsub)  # noqa: E731
    wsb.callback = wscb
    wsub_refs = [weakref.ref(wsa), weakref.ref(wsb), weakref.ref(wscb), weakref.ref(wsub)]
    del wsa, wsb, wscb, wclaim2, wsub, inner_wmv
    _assert_zero_leaked_weakrefs(wsub_refs)
    assert sq.empty()
    sq.put_nowait(b"unlocked")
    assert sq.get_nowait() == b"unlocked"


@pytest.mark.skipif(sys.version_info < (3, 12), reason="Python 3.12+ __buffer__ protocol required")
def test_gc_cycle_custom_buffer_objects_passed_to_queues(
    queue_factory: Callable[..., Any],
    native_queue_cls: type[Any],
) -> None:
    q = queue_factory(native_queue_cls, capacity=4, slot_size=8)

    b1 = _CustomBuffer(b"buf-0001")
    b2 = _CustomBuffer(b"buf-0002")
    b1.peer = b2
    b2.peer = b1
    b1.callback = lambda: (b1, b2)
    b2.callback = lambda: (b2, b1)

    q.put(b1, block=False)
    assert q.put_many([b1, b2], block=False) == 2
    assert q.get_many(3, block=False) == [b"buf-0001", b"buf-0001", b"buf-0002"]

    q.put(b"target00")
    assert q.get_into(b1, block=False) == 8
    assert bytes(b1._backing) == b"target00"

    # Also after an error path (full queue).
    q.put(b"11111111")
    q.put(b"22222222")
    q.put(b"33333333")
    q.put(b"44444444")
    with pytest.raises(std_queue.Full):
        q.put_nowait(b2)

    refs = [weakref.ref(b1), weakref.ref(b2), weakref.ref(b1.callback), weakref.ref(b2.callback)]
    del b1, b2
    _assert_zero_leaked_weakrefs(refs)
