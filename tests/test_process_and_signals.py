"""Multi-process, fork, signal interruption, lifecycle, and descriptor tests."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import gc
import multiprocessing as mp
from multiprocessing import shared_memory
import os
import pickle
import queue as std_queue
import signal
import struct
import threading
import time
from typing import Any
import zlib

import pytest

from fast_multiprocessing import (
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SpscQueue,
)

INLINE_BOUNDARY_SIZE = 65_536
DETACHED_BOUNDARY_SIZE = 65_537

HEADER_MAGIC = 0x4641_5354_4D50_5132
HEADER_VERSION = 2
QUEUE_FLAGS: dict[type[Any], int] = {
    Queue: 0,
    FixedSpscQueue: 1,
    SpscQueue: 2,
    FixedQueue: 3,
}

NATIVE_QUEUE_CLASSES: tuple[type[Any], ...] = (
    Queue,
    SpscQueue,
    FixedQueue,
    FixedSpscQueue,
)
FIXED_QUEUE_CLASSES: tuple[type[FixedQueue] | type[FixedSpscQueue], ...] = (
    FixedQueue,
    FixedSpscQueue,
)
MPMC_QUEUE_CLASSES: tuple[type[Queue] | type[FixedQueue], ...] = (Queue, FixedQueue)
SPSC_QUEUE_CLASSES: tuple[type[SpscQueue] | type[FixedSpscQueue], ...] = (
    SpscQueue,
    FixedSpscQueue,
)

_FORK_AVAILABLE = hasattr(os, "fork")


def _make_native_queue(
    cls: type[Any],
    capacity: int,
    size: int,
    **kwargs: Any,
) -> Any:
    if cls in FIXED_QUEUE_CLASSES:
        return cls(capacity=capacity, record_size=size, **kwargs)
    return cls(capacity=capacity, slot_size=size, **kwargs)


def _make_payload(size: int, *, tag: int = 0) -> bytes:
    if size == 0:
        return b""
    seed = bytes(((tag + i * 31) & 0xFF) for i in range(min(size, 251)))
    repeats, rem = divmod(size, len(seed))
    return seed * repeats + seed[:rem]


def _fixed_payload(producer_id: int, index: int) -> bytes:
    return f"{producer_id:02d}:{index:05d}".encode("ascii")


def _close_mp_queues(*queues: Any) -> None:
    for q in queues:
        try:
            q.close()
        except Exception:
            pass
        join_thread = getattr(q, "join_thread", None)
        if callable(join_thread):
            try:
                join_thread()
            except Exception:
                pass


def _wait_until_full(q: Any, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while not q.full():
        if time.monotonic() >= deadline:
            raise AssertionError("timed out waiting for queue to become full")
        time.sleep(0.001)


def _start_method_params() -> list[Any]:
    available = set(mp.get_all_start_methods())
    params: list[Any] = []
    for method in ("spawn", "fork", "forkserver"):
        marks: list[Any] = [pytest.mark.process]
        if method == "fork":
            marks.append(pytest.mark.fork)
        if method not in available:
            marks.append(pytest.mark.skip(reason=f"start method {method!r} unavailable"))
        params.append(pytest.param(method, marks=marks, id=method))
    return params


START_METHOD_PARAMS = _start_method_params()


def _collect_forked_child(pid: int, r_fd: int, w_fd: int) -> None:
    """Wait for a forked child and fail with any diagnostic message written to `w_fd`."""
    os.close(w_fd)
    chunks: list[bytes] = []
    try:
        while True:
            chunk = os.read(r_fd, 4096)
            if not chunk:
                break
            chunks.append(chunk)
    finally:
        os.close(r_fd)
    _, status = os.waitpid(pid, 0)
    exitcode = os.waitstatus_to_exitcode(status)
    err_msg = b"".join(chunks).decode("utf-8", "replace")
    assert exitcode == 0, f"forked child failed (exitcode={exitcode}): {err_msg}"


# ---------------------------------------------------------------------------
# Top-level picklable worker functions for spawn / fork / forkserver
# ---------------------------------------------------------------------------


def _child_put(q: Any, payload: Any) -> None:
    q.put(payload)


def _child_get(q: Any, out: Any) -> None:
    out.put(q.get())


def _child_get_timeout(q: Any, out: Any, timeout: float = 2.0) -> None:
    out.put(q.get(timeout=timeout))


def _child_get_claim_limit(q: Any, out: Any) -> None:
    out.put(q.producer_claim_limit)


def _spsc_claim_put_worker(q: Any, payload: bytes) -> None:
    with q.claim_put(len(payload), timeout=2.0) as dst:
        dst[:] = payload


def _spsc_claim_get_worker(q: Any, out: Any) -> None:
    with q.claim_get(timeout=2.0) as src:
        out.put(bytes(src))


@dataclass
class SampleTask:
    task_id: int
    tags: list[str]
    score: float


def _oob_worker(oq: ObjectQueue, count: int) -> None:
    for i in range(count):
        buf = bytearray(f"frame-{i:04d}-".encode() * 64)
        oq.put(
            {
                "index": i,
                "task": SampleTask(i, ["linux-x86_64", "apple-silicon"], i * 1.5),
                "buffer": pickle.PickleBuffer(buf),
            }
        )


def _spsc_zero_copy_producer(q: SpscQueue, count: int) -> None:
    for i in range(count):
        payload = f"zero-copy-{i:04d}".encode()
        with q.claim_put(len(payload)) as slot:
            slot[:] = payload


def _stress_producer(q: Queue, producer_id: int, count: int) -> None:
    for index in range(count):
        q.put(f"{producer_id}:{index}".encode("ascii"))


def _stress_fixed_producer(q: FixedQueue, producer_id: int, count: int) -> None:
    for index in range(count):
        q.put(_fixed_payload(producer_id, index))


def _stress_consumer(q: Any, total: int, out: Any) -> None:
    seen: list[bytes] = []
    for _ in range(total):
        seen.append(q.get(timeout=5.0))
    out.put(seen)


def _stress_consumer_until_empty(q: Any, out: Any) -> None:
    seen: list[bytes] = []
    while True:
        try:
            seen.append(q.get(timeout=0.05))
        except std_queue.Empty:
            out.put(seen)
            return


def _crc_producer_worker(
    q: Queue,
    producer_id: int,
    count: int,
    sizes: tuple[int, ...],
) -> None:
    for seq in range(count):
        total_len = sizes[(producer_id + seq) % len(sizes)]
        body_len = total_len - 16
        body = _make_payload(body_len, tag=(producer_id * 37 + seq) & 0xFF)
        crc = zlib.crc32(body) & 0xFFFFFFFF
        frame = struct.pack("<IIII", producer_id, seq, body_len, crc) + body
        q.put(frame, timeout=10.0)


def _crc_consumer_worker(q: Queue, out: Any) -> None:
    received: list[tuple[int, int, int]] = []
    while True:
        try:
            frame = q.get(timeout=10.0)
        except RuntimeError as exc:
            if "closed" in str(exc):
                out.put(received)
                return
            raise
        producer_id, seq, body_len, expected_crc = struct.unpack_from("<IIII", frame, 0)
        body = memoryview(frame)[16:]
        try:
            assert len(body) == body_len, f"length mismatch: {len(body)} != {body_len}"
            actual_crc = zlib.crc32(body) & 0xFFFFFFFF
            assert actual_crc == expected_crc, f"CRC32 mismatch for ({producer_id}, {seq})"
        finally:
            body.release()
        received.append((producer_id, seq, len(frame)))


def _blocked_close_waiter(q: Any, ready_q: Any, result_q: Any) -> None:
    ready_q.put("ready")
    try:
        q.get(timeout=30.0)
    except RuntimeError as exc:
        result_q.put(str(exc))


def _sigint_op_worker(
    q: Any,
    op: str,
    arg: Any,
    ready_q: Any,
    result_q: Any,
    check_guard: bool = False,
) -> None:
    signal.signal(signal.SIGINT, signal.default_int_handler)

    # Pre-allocate buffers/objects before signaling readiness so the child parks promptly.
    batch_buf = bytearray(arg[0]) if op == "get_batch_into" else None
    oob_obj = {"buf": pickle.PickleBuffer(bytearray(b"x" * arg))} if op == "obj_put_oob" else None

    ready_q.put("ready")
    try:
        if op == "put":
            q.put(arg, timeout=30.0)
        elif op == "get":
            q.get(timeout=30.0)
        elif op == "put_many":
            q.put_many(arg, timeout=30.0)
        elif op == "put_batch":
            buf, stride = arg
            q.put_batch(buf, stride=stride, timeout=30.0)
        elif op == "get_many":
            q.get_many(arg, timeout=30.0)
        elif op == "get_batch_into":
            assert batch_buf is not None
            q.get_batch_into(batch_buf, arg[1], timeout=30.0)
        elif op == "claim_put":
            q.claim_put(arg, timeout=30.0)
        elif op == "claim_get":
            q.claim_get(timeout=30.0)
        elif op == "obj_put_oob":
            assert oob_obj is not None
            q.put(oob_obj, timeout=30.0)
        else:
            raise AssertionError(f"unknown op: {op}")
    except KeyboardInterrupt as exc:
        sent = getattr(exc, "sent", None)
        guard_ok = True
        if check_guard:
            if op in ("claim_put", "obj_put_oob"):
                try:
                    if op == "claim_put":
                        q.put_nowait(b"x" * arg)
                    else:
                        q.put_nowait({"check": 1})
                    guard_ok = False
                except std_queue.Full:
                    pass
                except RuntimeError:
                    guard_ok = False
                if op == "claim_put":
                    try:
                        q.claim_put(arg, block=False)
                        guard_ok = False
                    except std_queue.Full:
                        pass
                    except RuntimeError:
                        guard_ok = False
            elif op == "claim_get":
                try:
                    q.get_nowait()
                    guard_ok = False
                except std_queue.Empty:
                    pass
                except RuntimeError:
                    guard_ok = False
                try:
                    q.claim_get(block=False)
                    guard_ok = False
                except std_queue.Empty:
                    pass
                except RuntimeError:
                    guard_ok = False
        result_q.put(("interrupted", sent, guard_ok))
        return
    result_q.put(("unexpected_return", None, False))


def _run_sigint_op(
    q: Any,
    op: str,
    arg: Any = None,
    *,
    wait_until_full: bool = False,
    check_guard: bool = False,
    max_elapsed: float = 0.5,
) -> tuple[Any, bool]:
    ctx = mp.get_context("spawn")
    ready_q = ctx.Queue()
    result_q = ctx.Queue()
    child = ctx.Process(
        target=_sigint_op_worker,
        args=(q, op, arg, ready_q, result_q, check_guard),
    )
    try:
        child.start()
        assert ready_q.get(timeout=5.0) == "ready"
        if wait_until_full:
            _wait_until_full(q)
        time.sleep(0.03)
        t0 = time.perf_counter()
        assert child.pid is not None
        os.kill(child.pid, signal.SIGINT)
        status, sent, guard_ok = result_q.get(timeout=2.0)
        elapsed = time.perf_counter() - t0
        child.join(2.0)
        assert child.exitcode == 0
        assert status == "interrupted"
        assert elapsed < max_elapsed
        return sent, guard_ok
    finally:
        if child.is_alive():
            child.kill()
            child.join(1.0)
        _close_mp_queues(ready_q, result_q)


# ---------------------------------------------------------------------------
# 1. Multi-process transfer & start-method tests (from test_queue_process.py)
# ---------------------------------------------------------------------------


@pytest.mark.process
def test_spawned_child_can_put_into_parent_queue(queue_factory: Callable[..., Any]) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(Queue, capacity=4, slot_size=32)
    child = ctx.Process(target=_child_put, args=(q, b"from-child"))
    child.start()
    child.join(5)
    assert child.exitcode == 0
    assert q.get() == b"from-child"


@pytest.mark.process
def test_spawned_child_can_get_from_parent_queue(queue_factory: Callable[..., Any]) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(Queue, capacity=4, slot_size=32)
    result = ctx.Queue()
    try:
        q.put(b"from-parent")
        child = ctx.Process(target=_child_get, args=(q, result))
        child.start()
        child.join(5)
        assert child.exitcode == 0
        assert result.get(timeout=1) == b"from-parent"
    finally:
        _close_mp_queues(result)


@pytest.mark.process
def test_spawned_child_preserves_producer_claim_limit(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(Queue, capacity=4, slot_size=32, producer_claim_limit=3)
    result = ctx.Queue()
    try:
        child = ctx.Process(target=_child_get_claim_limit, args=(q, result))
        child.start()
        child.join(5)
        assert child.exitcode == 0
        assert result.get(timeout=1) == 3
    finally:
        _close_mp_queues(result)


@pytest.mark.process
def test_spsc_spawned_child_can_put_into_parent_queue(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(SpscQueue, capacity=4, slot_size=32)
    child = ctx.Process(target=_child_put, args=(q, b"from-child"))
    child.start()
    child.join(5)
    assert child.exitcode == 0
    assert q.get() == b"from-child"


@pytest.mark.process
def test_spsc_spawned_child_can_get_from_parent_queue(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(SpscQueue, capacity=4, slot_size=32)
    result = ctx.Queue()
    try:
        q.put(b"from-parent")
        child = ctx.Process(target=_child_get, args=(q, result))
        child.start()
        child.join(5)
        assert child.exitcode == 0
        assert result.get(timeout=1) == b"from-parent"
    finally:
        _close_mp_queues(result)


@pytest.mark.process
def test_fixed_spawned_child_can_put_into_parent_queue(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(FixedQueue, capacity=4, record_size=16)
    child = ctx.Process(target=_child_put, args=(q, b"from-child-00000"))
    child.start()
    child.join(5)
    assert child.exitcode == 0
    assert q.get() == b"from-child-00000"


@pytest.mark.process
def test_fixed_spawned_child_can_get_from_parent_queue(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(FixedQueue, capacity=4, record_size=16)
    result = ctx.Queue()
    try:
        q.put(b"from-parent-0000")
        child = ctx.Process(target=_child_get, args=(q, result))
        child.start()
        child.join(5)
        assert child.exitcode == 0
        assert result.get(timeout=1) == b"from-parent-0000"
    finally:
        _close_mp_queues(result)


@pytest.mark.process
def test_fixed_spawned_child_preserves_producer_claim_limit(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(FixedQueue, capacity=4, record_size=16, producer_claim_limit=2)
    result = ctx.Queue()
    try:
        child = ctx.Process(target=_child_get_claim_limit, args=(q, result))
        child.start()
        child.join(5)
        assert child.exitcode == 0
        assert result.get(timeout=1) == 2
    finally:
        _close_mp_queues(result)


@pytest.mark.process
def test_fixed_spsc_spawned_child_can_put_into_parent_queue(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(FixedSpscQueue, capacity=4, record_size=16)
    child = ctx.Process(target=_child_put, args=(q, b"from-child-00000"))
    child.start()
    child.join(5)
    assert child.exitcode == 0
    assert q.get() == b"from-child-00000"


@pytest.mark.process
def test_fixed_spsc_spawned_child_can_get_from_parent_queue(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(FixedSpscQueue, capacity=4, record_size=16)
    result = ctx.Queue()
    try:
        q.put(b"from-parent-0000")
        child = ctx.Process(target=_child_get, args=(q, result))
        child.start()
        child.join(5)
        assert child.exitcode == 0
        assert result.get(timeout=1) == b"from-parent-0000"
    finally:
        _close_mp_queues(result)


@pytest.mark.process
@pytest.mark.parametrize("method", START_METHOD_PARAMS)
@pytest.mark.parametrize(
    ("cls", "size", "kwargs", "child_payload", "parent_payload"),
    [
        (Queue, 32, {}, b"from-child", b"from-parent"),
        (FixedQueue, 16, {}, b"from-child-00000", b"from-parent-0000"),
        (SpscQueue, 32, {}, b"from-child", b"from-parent"),
        (FixedSpscQueue, 16, {}, b"from-child-00000", b"from-parent-0000"),
        (
            ObjectQueue,
            1024,
            {"spsc": False},
            {"role": "child", "values": [1, 2, 3]},
            {"role": "parent", "values": [4, 5, 6]},
        ),
        (
            ObjectQueue,
            1024,
            {"spsc": True},
            {"role": "child", "values": [1, 2, 3]},
            {"role": "parent", "values": [4, 5, 6]},
        ),
    ],
    ids=[
        "Queue",
        "FixedQueue",
        "SpscQueue",
        "FixedSpscQueue",
        "ObjectQueue_mpmc",
        "ObjectQueue_spsc",
    ],
)
def test_all_queues_put_and_get_across_start_methods(
    method: str,
    cls: type[Any],
    size: int,
    kwargs: dict[str, Any],
    child_payload: Any,
    parent_payload: Any,
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context(method)
    q = queue_factory(cls, capacity=4, slot_size=size, **kwargs)
    result = ctx.SimpleQueue()
    try:
        p_put = ctx.Process(target=_child_put, args=(q, child_payload))
        p_put.start()
        p_put.join(5)
        assert p_put.exitcode == 0
        assert q.get(timeout=1.0) == child_payload

        q.put(parent_payload)
        get_target = _child_get_timeout if cls is ObjectQueue else _child_get
        p_get = ctx.Process(target=get_target, args=(q, result))
        p_get.start()
        p_get.join(5)
        assert p_get.exitcode == 0
        assert result.get() == parent_payload
    finally:
        _close_mp_queues(result)


@pytest.mark.process
@pytest.mark.parametrize("method", START_METHOD_PARAMS)
@pytest.mark.parametrize(
    ("cls", "size"),
    [(SpscQueue, 16), (FixedSpscQueue, 8)],
    ids=["SpscQueue", "FixedSpscQueue"],
)
def test_spsc_sequential_worker_handoff_across_start_methods(
    method: str,
    cls: type[Any],
    size: int,
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context(method)
    q = queue_factory(cls, capacity=4, slot_size=size)
    out = ctx.SimpleQueue()
    try:
        p1 = ctx.Process(target=_child_put, args=(q, b"first000"))
        p1.start()
        p1.join(5)
        assert p1.exitcode == 0

        p2 = ctx.Process(target=_child_put, args=(q, b"second00"))
        p2.start()
        p2.join(5)
        assert p2.exitcode == 0

        assert q.qsize() == 2
        assert q.get_nowait() == b"first000"
        assert q.get_nowait() == b"second00"

        q.put(b"third000")
        q.put(b"fourth00")

        c1 = ctx.Process(target=_child_get, args=(q, out))
        c1.start()
        c1.join(5)
        assert c1.exitcode == 0

        c2 = ctx.Process(target=_child_get, args=(q, out))
        c2.start()
        c2.join(5)
        assert c2.exitcode == 0

        assert [out.get(), out.get()] == [b"third000", b"fourth00"]
        assert q.empty()
    finally:
        _close_mp_queues(out)


@pytest.mark.process
@pytest.mark.parametrize("method", START_METHOD_PARAMS)
@pytest.mark.parametrize(
    ("cls", "size", "payload"),
    [
        (SpscQueue, 32, b"zero-copy-claim"),
        (FixedSpscQueue, 16, b"fixed-zero-copy!"),
    ],
    ids=["SpscQueue", "FixedSpscQueue"],
)
def test_zero_copy_claims_across_start_methods(
    method: str,
    cls: type[Any],
    size: int,
    payload: bytes,
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context(method)
    q = queue_factory(cls, capacity=4, slot_size=size)
    out = ctx.SimpleQueue()
    try:
        prod = ctx.Process(target=_spsc_claim_put_worker, args=(q, payload))
        cons = ctx.Process(target=_spsc_claim_get_worker, args=(q, out))
        cons.start()
        prod.start()
        prod.join(5)
        cons.join(5)
        assert prod.exitcode == 0
        assert cons.exitcode == 0
        assert out.get() == payload
    finally:
        _close_mp_queues(out)


@pytest.mark.process
def test_spsc_claim_put_and_claim_get_across_spawned_process(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    count = 64
    q = queue_factory(SpscQueue, capacity=16, slot_size=64)
    proc = ctx.Process(target=_spsc_zero_copy_producer, args=(q, count))
    try:
        proc.start()
        received: list[bytes] = []
        for _ in range(count):
            with q.claim_get(timeout=5.0) as mv:
                received.append(bytes(mv))
        proc.join(5.0)
        assert proc.exitcode == 0
        assert received == [f"zero-copy-{i:04d}".encode() for i in range(count)]
    finally:
        if proc.is_alive():
            proc.kill()
            proc.join(1.0)


@pytest.mark.process
def test_object_queue_across_spawned_processes(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    count = 32
    oq = queue_factory(ObjectQueue, capacity=8, slot_size=8192, spsc=True)
    child = ctx.Process(target=_oob_worker, args=(oq, count))
    try:
        child.start()
        for i in range(count):
            msg = oq.get(timeout=5.0)
            assert msg["index"] == i
            assert msg["task"] == SampleTask(i, ["linux-x86_64", "apple-silicon"], i * 1.5)
            expected = f"frame-{i:04d}-".encode() * 64
            assert bytes(memoryview(msg["buffer"])) == expected
        child.join(5.0)
        assert child.exitcode == 0
    finally:
        if child.is_alive():
            child.kill()
            child.join(1.0)


# ---------------------------------------------------------------------------
# 2. Multi-process stress & CRC32 integrity tests (from test_queue_stress.py + new)
# ---------------------------------------------------------------------------


@pytest.mark.process
@pytest.mark.stress
def test_many_producers_deliver_every_message_once(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    producer_count = 4
    messages_per_producer = 128
    total = producer_count * messages_per_producer
    q = queue_factory(Queue, capacity=16, slot_size=32)
    out = ctx.Queue()
    try:
        consumer = ctx.Process(target=_stress_consumer, args=(q, total, out))
        producers = [
            ctx.Process(
                target=_stress_producer,
                args=(q, producer_id, messages_per_producer),
            )
            for producer_id in range(producer_count)
        ]
        consumer.start()
        for process in producers:
            process.start()
        for process in producers:
            process.join(10)
            assert process.exitcode == 0
        consumer.join(10)
        assert consumer.exitcode == 0
        seen = out.get(timeout=1)
        expected = {
            f"{producer_id}:{index}".encode("ascii")
            for producer_id in range(producer_count)
            for index in range(messages_per_producer)
        }
        assert set(seen) == expected
        assert len(seen) == total
    finally:
        _close_mp_queues(out)


@pytest.mark.process
@pytest.mark.stress
def test_fixed_queue_many_producers_deliver_every_record_once(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    producer_count = 4
    messages_per_producer = 128
    total = producer_count * messages_per_producer
    q = queue_factory(FixedQueue, capacity=16, record_size=8)
    out = ctx.Queue()
    try:
        consumer = ctx.Process(target=_stress_consumer, args=(q, total, out))
        producers = [
            ctx.Process(
                target=_stress_fixed_producer,
                args=(q, producer_id, messages_per_producer),
            )
            for producer_id in range(producer_count)
        ]
        consumer.start()
        for process in producers:
            process.start()
        for process in producers:
            process.join(10)
            assert process.exitcode == 0
        consumer.join(10)
        assert consumer.exitcode == 0
        seen = out.get(timeout=1)
        expected = {
            _fixed_payload(producer_id, index)
            for producer_id in range(producer_count)
            for index in range(messages_per_producer)
        }
        assert set(seen) == expected
        assert len(seen) == total
    finally:
        _close_mp_queues(out)


@pytest.mark.process
@pytest.mark.stress
def test_many_consumers_partition_messages_without_duplicates(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    total = 256
    q = queue_factory(Queue, capacity=total, slot_size=32)
    expected = {f"msg:{index}".encode("ascii") for index in range(total)}
    for index in range(total):
        q.put(f"msg:{index}".encode("ascii"))
    out = ctx.Queue()
    try:
        consumers = [
            ctx.Process(target=_stress_consumer_until_empty, args=(q, out))
            for _ in range(4)
        ]
        for process in consumers:
            process.start()
        for process in consumers:
            process.join(10)
            assert process.exitcode == 0
        merged: list[bytes] = []
        for _ in consumers:
            merged.extend(out.get(timeout=1))
        assert len(merged) == total
        assert len(set(merged)) == total
        assert set(merged) == expected
    finally:
        _close_mp_queues(out)


@pytest.mark.process
@pytest.mark.stress
def test_fixed_queue_many_consumers_partition_records_without_duplicates(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    total = 256
    q = queue_factory(FixedQueue, capacity=total, record_size=8)
    expected = {_fixed_payload(0, index) for index in range(total)}
    for index in range(total):
        q.put(_fixed_payload(0, index))
    out = ctx.Queue()
    try:
        consumers = [
            ctx.Process(target=_stress_consumer_until_empty, args=(q, out))
            for _ in range(4)
        ]
        for process in consumers:
            process.start()
        for process in consumers:
            process.join(10)
            assert process.exitcode == 0
        merged: list[bytes] = []
        for _ in consumers:
            merged.extend(out.get(timeout=1))
        assert len(merged) == total
        assert len(set(merged)) == total
        assert set(merged) == expected
    finally:
        _close_mp_queues(out)


@pytest.mark.process
@pytest.mark.stress
def test_mpmc_four_producers_four_consumers_crc32_integrity(
    queue_factory: Callable[..., Any],
) -> None:
    """4P x 4C MPMC stress test mixing inline (<=64 KiB) and detached (>64 KiB) payloads."""
    ctx = mp.get_context("spawn")
    producer_count = 4
    consumer_count = 4
    sizes = (
        16,                      # empty body + 16-byte header (inline)
        272,                     # small inline
        16_400,                  # medium inline
        INLINE_BOUNDARY_SIZE,    # exact 64 KiB inline boundary
        DETACHED_BOUNDARY_SIZE,  # exact >64 KiB detached boundary
        66_560,                  # larger detached payload
    )
    items_per_producer = len(sizes) * 8  # 48 per producer -> 192 total items
    total = producer_count * items_per_producer

    q = queue_factory(Queue, capacity=32, slot_size=66_560)
    out = ctx.Queue()
    producers = [
        ctx.Process(
            target=_crc_producer_worker,
            args=(q, pid, items_per_producer, sizes),
        )
        for pid in range(producer_count)
    ]
    consumers = [
        ctx.Process(target=_crc_consumer_worker, args=(q, out))
        for _ in range(consumer_count)
    ]
    try:
        for consumer in consumers:
            consumer.start()
        for producer in producers:
            producer.start()

        for producer in producers:
            producer.join(30)
            assert producer.exitcode == 0

        # Closing after all producers exit guarantees every produced item is drained
        # before any consumer observes RuntimeError("queue is closed").
        q.close()

        for consumer in consumers:
            consumer.join(30)
            assert consumer.exitcode == 0

        all_records: list[tuple[int, int, int]] = []
        for _ in range(consumer_count):
            all_records.extend(out.get(timeout=2))

        keys = [(pid, seq) for pid, seq, _ in all_records]
        observed_sizes = {length for _, _, length in all_records}
        expected_keys = {
            (pid, seq)
            for pid in range(producer_count)
            for seq in range(items_per_producer)
        }
        assert len(all_records) == total
        assert len(set(keys)) == total
        assert set(keys) == expected_keys
        assert any(length <= INLINE_BOUNDARY_SIZE for length in observed_sizes)
        assert any(length > INLINE_BOUNDARY_SIZE for length in observed_sizes)
        assert q.empty()
    finally:
        for proc in (*producers, *consumers):
            if proc.is_alive():
                proc.kill()
                proc.join(1.0)
        _close_mp_queues(out)


# ---------------------------------------------------------------------------
# 3. Signals (SIGINT) & lifecycle tests (from test_signals_and_lifecycle.py + expanded)
# ---------------------------------------------------------------------------


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("cls", (Queue, SpscQueue), ids=lambda c: c.__name__)
def test_blocked_get_responds_promptly_to_sigint(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=2, slot_size=16)
    _run_sigint_op(q, "get", max_elapsed=0.5)


@pytest.mark.signal
@pytest.mark.process
def test_blocked_put_responds_promptly_to_sigint(
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(FixedSpscQueue, capacity=2, record_size=8)
    q.put(b"00000000")
    q.put(b"11111111")
    _run_sigint_op(q, "put", b"22222222", max_elapsed=0.5)


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_sigint_blocking_put_and_get_all_native_queues(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q_empty = queue_factory(cls, capacity=2, slot_size=16)
    _run_sigint_op(q_empty, "get")

    q_full = queue_factory(cls, capacity=2, slot_size=16)
    filler = b"a" * 16
    q_full.put(filler)
    q_full.put(filler)
    _run_sigint_op(q_full, "put", b"b" * 16)


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("cls", (Queue, SpscQueue), ids=lambda c: c.__name__)
def test_sigint_blocking_put_and_get_detached_payload(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q_empty = queue_factory(cls, capacity=2, slot_size=DETACHED_BOUNDARY_SIZE)
    _run_sigint_op(q_empty, "get")

    q_full = queue_factory(cls, capacity=2, slot_size=DETACHED_BOUNDARY_SIZE)
    detached = _make_payload(DETACHED_BOUNDARY_SIZE, tag=7)
    q_full.put(detached)
    q_full.put(detached)
    _run_sigint_op(q_full, "put", detached)


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_sigint_blocking_get_many_and_get_batch_into(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=4, slot_size=8)
    _run_sigint_op(q, "get_many", 4)
    _run_sigint_op(q, "get_batch_into", (4 * 8, 4))


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_sigint_put_many_reports_partial_and_zero_sent(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    # 1. Partial commit before full ring: send 6 items into capacity-4 queue -> sent == 4.
    kwargs = {"producer_claim_limit": 2} if cls in MPMC_QUEUE_CLASSES else {}
    q_partial = queue_factory(cls, capacity=4, slot_size=8, **kwargs)
    items = [f"item{i:04d}".encode("ascii") for i in range(6)]
    sent, _ = _run_sigint_op(q_partial, "put_many", items, wait_until_full=True)
    assert sent == 4
    drained = [q_partial.get_nowait() for _ in range(4)]
    assert drained == items[:4]
    assert q_partial.empty()

    # 2. Pre-filled slot + multi-chunk commit: 1 pre-filled slot -> sent == 3.
    q_prefilled = queue_factory(cls, capacity=4, slot_size=8, **kwargs)
    q_prefilled.put(b"prefill!")
    sent_pre, _ = _run_sigint_op(q_prefilled, "put_many", items, wait_until_full=True)
    assert sent_pre == 3
    drained_pre = [q_prefilled.get_nowait() for _ in range(4)]
    assert drained_pre == [b"prefill!", *items[:3]]
    assert q_prefilled.empty()

    # 3. Already full queue: sent == 0.
    q_full = queue_factory(cls, capacity=2, slot_size=8, **kwargs)
    q_full.put(b"full0000")
    q_full.put(b"full0001")
    sent_zero, _ = _run_sigint_op(q_full, "put_many", items[:2])
    assert sent_zero == 0
    assert [q_full.get_nowait(), q_full.get_nowait()] == [b"full0000", b"full0001"]


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_sigint_put_batch_reports_partial_and_zero_sent(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    kwargs = {"producer_claim_limit": 2} if cls in MPMC_QUEUE_CLASSES else {}
    q_partial = queue_factory(cls, capacity=4, slot_size=8, **kwargs)
    records = [f"bat_{i:04d}".encode("ascii") for i in range(6)]
    batch_bytes = b"".join(records)
    sent, _ = _run_sigint_op(
        q_partial,
        "put_batch",
        (batch_bytes, 8),
        wait_until_full=True,
    )
    assert sent == 4
    drained = [q_partial.get_nowait() for _ in range(4)]
    assert drained == records[:4]
    assert q_partial.empty()

    q_full = queue_factory(cls, capacity=2, slot_size=8, **kwargs)
    q_full.put(b"full0000")
    q_full.put(b"full0001")
    sent_zero, _ = _run_sigint_op(q_full, "put_batch", (batch_bytes[:16], 8))
    assert sent_zero == 0


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_sigint_detached_put_many_and_put_batch_partial_sent(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    chunk_size = 20_000
    items = [_make_payload(chunk_size, tag=i) for i in range(5)]  # 100,000 B > 64 KiB

    q_many = queue_factory(cls, capacity=4, slot_size=chunk_size)
    sent_many, _ = _run_sigint_op(q_many, "put_many", items, wait_until_full=True)
    assert sent_many == 4
    assert [q_many.get_nowait() for _ in range(4)] == items[:4]
    assert q_many.empty()

    q_batch = queue_factory(cls, capacity=4, slot_size=chunk_size)
    batch_bytes = b"".join(items)
    sent_batch, _ = _run_sigint_op(
        q_batch,
        "put_batch",
        (batch_bytes, chunk_size),
        wait_until_full=True,
    )
    assert sent_batch == 4
    assert [q_batch.get_nowait() for _ in range(4)] == items[:4]
    assert q_batch.empty()


@pytest.mark.signal
@pytest.mark.process
def test_sigint_claim_get_and_claim_put_release_spsc_guards(
    queue_factory: Callable[..., Any],
) -> None:
    for cls in NATIVE_QUEUE_CLASSES:
        q_empty = queue_factory(cls, capacity=2, slot_size=8)
        _, guard_ok = _run_sigint_op(
            q_empty,
            "claim_get",
            check_guard=cls in SPSC_QUEUE_CLASSES,
        )
        assert guard_ok

    for cls in SPSC_QUEUE_CLASSES:
        q_full = queue_factory(cls, capacity=2, slot_size=8)
        q_full.put(b"00000000")
        q_full.put(b"11111111")
        _, guard_ok = _run_sigint_op(
            q_full,
            "claim_put",
            8,
            check_guard=True,
        )
        assert guard_ok


@pytest.mark.signal
@pytest.mark.process
@pytest.mark.parametrize("spsc", (False, True), ids=("object_mpmc", "object_spsc"))
def test_sigint_object_queue_blocking_operations(
    spsc: bool,
    queue_factory: Callable[..., Any],
) -> None:
    # 1. get / get_many on empty ObjectQueue
    oq_empty = queue_factory(ObjectQueue, capacity=4, slot_size=1024, spsc=spsc)
    _run_sigint_op(oq_empty, "get")
    _run_sigint_op(oq_empty, "get_many", 4)

    # 2. put (inline pickle) + put (PickleBuffer OOB -> claim_put on spsc=True) on full ObjectQueue
    oq_full = queue_factory(ObjectQueue, capacity=2, slot_size=1024, spsc=spsc)
    oq_full.put({"seq": 0})
    oq_full.put({"seq": 1})
    _run_sigint_op(oq_full, "put", {"seq": 2})
    _, guard_ok = _run_sigint_op(oq_full, "obj_put_oob", 64, check_guard=True)
    assert guard_ok

    # 3. put_many partial .sent and zero .sent on ObjectQueue
    oq_many = queue_factory(ObjectQueue, capacity=4, slot_size=1024, spsc=spsc)
    objs = [{"seq": i, "items": [i, i + 1]} for i in range(6)]
    sent, _ = _run_sigint_op(oq_many, "put_many", objs, wait_until_full=True)
    assert sent == 4
    assert [oq_many.get_nowait() for _ in range(4)] == objs[:4]
    assert oq_many.empty()

    sent_zero, _ = _run_sigint_op(oq_full, "put_many", objs[:2])
    assert sent_zero == 0


@pytest.mark.process
def test_close_immediately_wakes_parked_waiter_across_processes(
    queue_factory: Callable[..., Any],
) -> None:
    ctx = mp.get_context("spawn")
    q = queue_factory(FixedQueue, capacity=4, record_size=8)
    ready_q = ctx.Queue()
    result_q = ctx.Queue()
    child = ctx.Process(target=_blocked_close_waiter, args=(q, ready_q, result_q))
    try:
        child.start()
        assert ready_q.get(timeout=5.0) == "ready"
        time.sleep(0.03)

        t0 = time.perf_counter()
        q.close()
        msg = result_q.get(timeout=2.0)
        elapsed = time.perf_counter() - t0
        child.join(2.0)
        assert child.exitcode == 0
        assert "closed" in msg
        assert elapsed < 0.5
    finally:
        if child.is_alive():
            child.kill()
            child.join(1.0)
        _close_mp_queues(ready_q, result_q)


@pytest.mark.fork
@pytest.mark.process
@pytest.mark.skipif(not _FORK_AVAILABLE, reason="POSIX fork not available")
def test_fork_child_drop_does_not_unlink_parent_shared_memory(
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(Queue, capacity=4, slot_size=32)
    pid = os.fork()
    if pid == 0:
        try:
            q.put(b"from-forked-child")
            del q
        finally:
            os._exit(0)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    assert q.get(timeout=1.0) == b"from-forked-child"

    ctx = mp.get_context("spawn")
    ready_q = ctx.Queue()
    result_q = ctx.Queue()
    child = ctx.Process(target=_blocked_close_waiter, args=(q, ready_q, result_q))
    try:
        child.start()
        assert ready_q.get(timeout=5.0) == "ready"
        q.close()
        assert "closed" in result_q.get(timeout=2.0)
        child.join(2.0)
        assert child.exitcode == 0
    finally:
        if child.is_alive():
            child.kill()
            child.join(1.0)
        _close_mp_queues(ready_q, result_q)


def test_close_drains_queued_items_before_raising_closed(
    queue_factory: Callable[..., Any],
) -> None:
    for cls in NATIVE_QUEUE_CLASSES:
        q = queue_factory(cls, capacity=8, slot_size=4)
        q.put_many([b"aaa1", b"bbb2", b"ccc3", b"ddd4", b"eee5"])
        q.close()

        with pytest.raises(RuntimeError, match="closed"):
            q.put(b"nope", block=False)
        with pytest.raises(RuntimeError, match="closed"):
            q.put_many([b"nope"], block=False)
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
        batch_out = bytearray(4)
        assert q.get_batch_into(batch_out, 1, block=False) == 1
        assert bytes(batch_out) == b"eee5"

        with pytest.raises(RuntimeError, match="closed"):
            q.get(block=False)
        with pytest.raises(RuntimeError, match="closed"):
            q.get(block=True, timeout=0.5)
        with pytest.raises(RuntimeError, match="closed"):
            q.get_into(buf, block=False)
        with pytest.raises(RuntimeError, match="closed"):
            q.get_many(1, block=False)
        with pytest.raises(RuntimeError, match="closed"):
            q.get_batch_into(batch_out, 1, block=False)
        with pytest.raises(RuntimeError, match="closed"):
            q.claim_get(block=False)

    for spsc in (False, True):
        oq = queue_factory(ObjectQueue, capacity=4, slot_size=512, spsc=spsc)
        oq.put({"k": 1})
        oq.put({"k": 2})
        oq.close()
        with pytest.raises(RuntimeError, match="closed"):
            oq.put({"k": 3}, block=False)
        assert oq.get(block=False) == {"k": 1}
        assert oq.get(block=False) == {"k": 2}
        with pytest.raises(RuntimeError, match="closed"):
            oq.get(block=False)


@pytest.mark.stress
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
@pytest.mark.parametrize(
    "method",
    ("get", "get_into", "get_many", "get_batch_into", "claim_get"),
)
def test_put_then_close_never_reports_closed_before_last_message(
    cls: type[Any],
    method: str,
) -> None:
    trials = int(os.environ.get("FMP_CLOSE_RACE_TRIALS", "3000"))
    payload = b"x" * 8

    def receive(q: Any) -> bytes:
        if method == "get":
            return q.get(timeout=5.0)
        if method == "get_into":
            buf = bytearray(8)
            n = q.get_into(buf, timeout=5.0)
            return bytes(buf[:n])
        if method == "get_many":
            return q.get_many(1, timeout=5.0)[0]
        if method == "get_batch_into":
            buf = bytearray(8)
            q.get_batch_into(buf, 1, timeout=5.0)
            return bytes(buf)
        with q.claim_get(timeout=5.0) as view:
            return bytes(view)

    failures = 0
    for _ in range(trials):
        q = _make_native_queue(cls, 4, 8)
        result: list[object] = []
        started = threading.Event()

        def consumer(queue_obj: Any = q, out: list[object] = result, ev: threading.Event = started) -> None:
            ev.set()
            try:
                out.append(receive(queue_obj))
            except RuntimeError as exc:
                out.append(exc)

        t = threading.Thread(target=consumer)
        t.start()
        started.wait()
        q.put(payload)
        q.close()
        t.join(10.0)
        assert not t.is_alive()
        if result != [payload]:
            failures += 1
        del consumer, q
    assert failures == 0, f"{failures}/{trials} consumers saw Closed with a message still queued"


# ---------------------------------------------------------------------------
# 4. owner_pid fork guard tests (from test_review_queue_regressions.py + expanded)
# ---------------------------------------------------------------------------


@pytest.mark.fork
@pytest.mark.skipif(not _FORK_AVAILABLE, reason="requires fork")
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_child_dropping_read_claim_does_not_free_parents_slot(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=2, slot_size=1)
    q.put_many([b"A", b"B"])
    claim = q.claim_get(block=False)
    try:
        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(r_fd)
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(5)
            code = 0
            try:
                del claim
                gc.collect()
            except BaseException as exc:
                code = 1
                os.write(w_fd, f"{type(exc).__name__}: {exc}".encode("utf-8", "replace"))
            finally:
                os.close(w_fd)
            os._exit(code)
        _collect_forked_child(pid, r_fd, w_fd)
        # MPMC advances the read cursor on claim, so qsize alone cannot
        # establish whether the pinned slot is reusable.
        with pytest.raises(std_queue.Full):
            q.put_nowait(b"C")
    finally:
        claim.release()
    q.put_nowait(b"C")
    assert q.get_many(2, block=False) == [b"B", b"C"]


@pytest.mark.fork
@pytest.mark.skipif(not _FORK_AVAILABLE, reason="requires fork")
@pytest.mark.parametrize("cls", SPSC_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_child_exiting_write_claim_does_not_publish_for_parent(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=2, slot_size=1)
    claim = q.claim_put(1)
    with claim as view:
        view[:] = b"A"
        pid = os.fork()
        if pid == 0:
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(5)
            try:
                claim.__exit__(None, None, None)
            except RuntimeError:
                pass
            except BaseException:
                os._exit(1)
            os._exit(0)
        assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
        assert q.qsize() == 0, "child published its parent's claim"
    assert q.get_nowait() == b"A"
    with pytest.raises(std_queue.Empty):
        q.get_nowait()


@pytest.mark.fork
@pytest.mark.skipif(not _FORK_AVAILABLE, reason="requires fork")
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_fork_child_read_view_guards_and_entered_buffer_protection(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    # Scenario A: un-entered SlotReadView cannot be entered, exported, or released in child.
    q = queue_factory(cls, capacity=2, slot_size=4)
    q.put_many([b"1111", b"2222"])
    claim = q.claim_get(block=False)
    try:
        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(r_fd)
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(5)
            code = 0
            try:
                assert claim.nbytes == 4
                assert len(claim) == 4
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim.__enter__()
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim.release()
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim.__exit__(None, None, None)
                with pytest.raises(RuntimeError, match="forked child process"):
                    memoryview(claim)
                # Exception exit must not suppress active user exception.
                assert claim.__exit__(ValueError, ValueError("user"), None) is False
                del claim
                gc.collect()
            except BaseException as exc:
                code = 1
                os.write(w_fd, f"{type(exc).__name__}: {exc}".encode("utf-8", "replace"))
            finally:
                os.close(w_fd)
            os._exit(code)

        _collect_forked_child(pid, r_fd, w_fd)
        with pytest.raises(std_queue.Full):
            q.put_nowait(b"3333")
        if cls in SPSC_QUEUE_CLASSES:
            with pytest.raises(RuntimeError, match="claim_get"):
                q.get_nowait()
        with claim as mv:
            assert bytes(mv) == b"1111"
    finally:
        try:
            claim.release()
        except RuntimeError:
            pass
    q.put_nowait(b"3333")
    assert q.get_many(2, block=False) == [b"2222", b"3333"]

    # Scenario B: entered SlotReadView + live memoryview before fork.
    # Avoid `with` here so the forked frame holds only explicit local references.
    q2 = queue_factory(cls, capacity=2, slot_size=4)
    q2.put_many([b"aaaa", b"bbbb"])
    claim2 = q2.claim_get(block=False)
    mv2 = claim2.__enter__()
    try:
        r_fd2, w_fd2 = os.pipe()
        pid2 = os.fork()
        if pid2 == 0:
            os.close(r_fd2)
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(5)
            code = 0
            try:
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim2.release()
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim2.__exit__(None, None, None)
                mv2.release()
                del mv2
                del claim2
                gc.collect()
            except BaseException as exc:
                code = 1
                os.write(w_fd2, f"{type(exc).__name__}: {exc}".encode("utf-8", "replace"))
            finally:
                os.close(w_fd2)
            os._exit(code)

        _collect_forked_child(pid2, r_fd2, w_fd2)
        assert bytes(mv2) == b"aaaa"
        with pytest.raises(std_queue.Full):
            q2.put_nowait(b"cccc")
    finally:
        claim2.__exit__(None, None, None)
    q2.put_nowait(b"cccc")
    assert q2.get_many(2, block=False) == [b"bbbb", b"cccc"]


@pytest.mark.fork
@pytest.mark.skipif(not _FORK_AVAILABLE, reason="requires fork")
@pytest.mark.parametrize("cls", SPSC_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_fork_child_write_view_guards_and_abort_noop(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    # Scenario A: un-entered SlotWriteView in child.
    q = queue_factory(cls, capacity=2, slot_size=4)
    req_len = None if cls is SpscQueue else 4
    claim = q.claim_put(req_len)
    try:
        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(r_fd)
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(5)
            code = 0
            try:
                assert claim.slot_size == 4
                assert len(claim) == 4
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim.__enter__()
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim.commit(4)
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim.__exit__(None, None, None)
                with pytest.raises(RuntimeError, match="forked child process"):
                    memoryview(claim)
                # abort() in child must be a safe no-op that does not abort parent's claim.
                claim.abort()
                del claim
                gc.collect()
            except BaseException as exc:
                code = 1
                os.write(w_fd, f"{type(exc).__name__}: {exc}".encode("utf-8", "replace"))
            finally:
                os.close(w_fd)
            os._exit(code)

        _collect_forked_child(pid, r_fd, w_fd)
        assert q.qsize() == 0
        with pytest.raises(RuntimeError, match="claim_put"):
            q.put_nowait(b"xxxx")

        with claim as dst:
            dst[:] = b"good"
            if req_len is None:
                claim.commit(4)
    except Exception:
        claim.abort()
        raise
    assert q.get_nowait() == b"good"

    # Scenario B: entered SlotWriteView before fork; child abort/exit/release do not affect parent.
    q2 = queue_factory(cls, capacity=2, slot_size=4)
    claim2 = q2.claim_put(req_len)
    dst2 = claim2.__enter__()
    try:
        dst2[:] = b"keep"
        if req_len is None:
            claim2.commit(4)

        r_fd2, w_fd2 = os.pipe()
        pid2 = os.fork()
        if pid2 == 0:
            os.close(r_fd2)
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(5)
            code = 0
            try:
                claim2.abort()
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim2.commit(4)
                with pytest.raises(RuntimeError, match="forked child process"):
                    claim2.__exit__(None, None, None)
                dst2.release()
                del dst2
                del claim2
                gc.collect()
            except BaseException as exc:
                code = 1
                os.write(w_fd2, f"{type(exc).__name__}: {exc}".encode("utf-8", "replace"))
            finally:
                os.close(w_fd2)
            os._exit(code)

        _collect_forked_child(pid2, r_fd2, w_fd2)
        assert q2.empty()
    finally:
        claim2.__exit__(None, None, None)

    assert q2.get_nowait() == b"keep"
    assert q2.empty()


@pytest.mark.fork
@pytest.mark.skipif(not _FORK_AVAILABLE, reason="requires fork")
@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_fork_shared_memory_owner_pid_unlink_semantics(cls: type[Any]) -> None:
    q = _make_native_queue(cls, 4, 16)
    rebuild, desc = q.__reduce__()
    try:
        # 1. Child dropping inherited handle (without closing shared ring) must NOT unlink shm.
        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(r_fd)
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.alarm(5)
            code = 0
            try:
                q.put(b"0123456789abcdef")
                del q
                gc.collect()
            except BaseException as exc:
                code = 1
                os.write(w_fd, f"{type(exc).__name__}: {exc}".encode("utf-8", "replace"))
            finally:
                os.close(w_fd)
            os._exit(code)

        _collect_forked_child(pid, r_fd, w_fd)
        assert q.get(timeout=1.0) == b"0123456789abcdef"

        # Descriptor remains openable after child drop; dropping non-owner handle
        # (owner_pid=None) must also NOT unlink the segment.
        reopened = rebuild(*desc)
        reopened.put(b"via-reopened-123")
        del reopened
        gc.collect()

        reopened2 = rebuild(*desc)
        assert reopened2.get(timeout=1.0) == b"via-reopened-123"
        del reopened2
        gc.collect()
    finally:
        q.close()
        del q
        gc.collect()

    # 2. Dropping creator handle in owner_pid MUST unlink POSIX shared memory.
    with pytest.raises(RuntimeError, match="shm_open open failed"):
        rebuild(*desc)

    # 3. Parent unlinks creator handle while forked child keeps existing mmap open.
    q_live = _make_native_queue(cls, 4, 16)
    rebuild_live, desc_live = q_live.__reduce__()
    r_go, w_go = os.pipe()
    r_err, w_err = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(w_go)
        os.close(r_err)
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        signal.alarm(5)
        code = 0
        try:
            assert os.read(r_go, 1) == b"1"
            q_live.put(b"mapped-after-unl")
            assert q_live.get(timeout=1.0) == b"mapped-after-unl"
        except BaseException as exc:
            code = 1
            try:
                os.write(w_err, f"{type(exc).__name__}: {exc}".encode("utf-8", "replace"))
            except OSError:
                pass
        finally:
            try:
                os.close(r_go)
                os.close(w_err)
            except OSError:
                pass
        os._exit(code)

    os.close(r_go)
    os.close(w_err)
    try:
        del q_live
        gc.collect()
        with pytest.raises(RuntimeError, match="shm_open open failed"):
            rebuild_live(*desc_live)
        os.write(w_go, b"1")
    finally:
        os.close(w_go)
        chunks: list[bytes] = []
        try:
            while True:
                chunk = os.read(r_err, 4096)
                if not chunk:
                    break
                chunks.append(chunk)
        finally:
            os.close(r_err)
        _, status = os.waitpid(pid, 0)
        err_msg = b"".join(chunks).decode("utf-8", "replace")
        assert os.waitstatus_to_exitcode(status) == 0, err_msg


# ---------------------------------------------------------------------------
# 5. _from_descriptor error matrix across all 4 native queues
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_from_descriptor_rejects_truncated_and_extra_args(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=4, slot_size=16)
    rebuild, args = q.__reduce__()

    with pytest.raises(TypeError):
        cls._from_descriptor()
    with pytest.raises(TypeError):
        cls._from_descriptor("/fmp_missing")
    with pytest.raises(TypeError):
        cls._from_descriptor("/fmp_missing", 4)

    for prefix_len in range(3):
        with pytest.raises(TypeError):
            rebuild(*args[:prefix_len])

    with pytest.raises(TypeError):
        rebuild(*args, "unexpected-extra")


@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_from_descriptor_rejects_wrong_types(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=4, slot_size=16)
    name = q.__reduce__()[1][0]

    for bad_name in (123, None, b"/bytes_name", [name]):
        with pytest.raises(TypeError):
            cls._from_descriptor(bad_name, 4, 16)

    for bad_cap in ("4", None, 4.0, b"4"):
        with pytest.raises(TypeError):
            cls._from_descriptor(name, bad_cap, 16)

    for bad_size in ("16", None, 16.0, b"16"):
        with pytest.raises(TypeError):
            cls._from_descriptor(name, 4, bad_size)

    if cls in MPMC_QUEUE_CLASSES:
        for bad_limit in ("2", 2.0, b"2"):
            with pytest.raises(TypeError):
                cls._from_descriptor(name, 4, 16, bad_limit)


@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_from_descriptor_rejects_invalid_capacities_and_sizes(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=4, slot_size=16)
    name = q.__reduce__()[1][0]

    with pytest.raises((OverflowError, ValueError)):
        cls._from_descriptor(name, -1, 16)
    with pytest.raises((OverflowError, ValueError)):
        cls._from_descriptor(name, 4, -1)

    with pytest.raises((RuntimeError, ValueError), match="capacity must be greater than 0"):
        cls._from_descriptor(name, 0, 16)
    with pytest.raises((RuntimeError, ValueError), match="must be greater than 0"):
        cls._from_descriptor(name, 4, 0)
    with pytest.raises((RuntimeError, ValueError), match="capacity must fit in u32"):
        cls._from_descriptor(name, 1 << 32, 16)
    with pytest.raises((RuntimeError, ValueError), match="must fit in u32"):
        cls._from_descriptor(name, 4, 1 << 32)
    with pytest.raises((RuntimeError, ValueError), match="capacity mismatch"):
        cls._from_descriptor(name, 3, 16)

    if cls in MPMC_QUEUE_CLASSES:
        with pytest.raises((OverflowError, ValueError)):
            cls._from_descriptor(name, 4, 16, -1)
        with pytest.raises(ValueError, match="producer_claim_limit must be greater than 0"):
            cls._from_descriptor(name, 4, 16, 0)
        with pytest.raises((RuntimeError, ValueError), match="MPMC capacity must be at least 2"):
            cls._from_descriptor(name, 1, 16)
    else:
        with pytest.raises((RuntimeError, ValueError), match="capacity mismatch"):
            cls._from_descriptor(name, 1, 16)


@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_from_descriptor_rejects_nonexistent_and_unlinked_shared_memory(
    cls: type[Any],
) -> None:
    with pytest.raises((RuntimeError, OSError), match="shm_open open failed"):
        cls._from_descriptor("/fmp_nonexistent_999999_segment", 4, 16)
    with pytest.raises((RuntimeError, OSError, ValueError)):
        cls._from_descriptor("", 4, 16)
    with pytest.raises((RuntimeError, ValueError), match="nul byte"):
        cls._from_descriptor("/fmp_bad\x00name", 4, 16)

    q = _make_native_queue(cls, 4, 16)
    rebuild, args = q.__reduce__()
    q.close()
    del q
    gc.collect()
    with pytest.raises((RuntimeError, OSError), match="shm_open open failed"):
        rebuild(*args)


@pytest.mark.parametrize("cls", NATIVE_QUEUE_CLASSES, ids=lambda c: c.__name__)
def test_from_descriptor_rejects_mismatched_and_corrupted_metadata(
    cls: type[Any],
    queue_factory: Callable[..., Any],
) -> None:
    q = queue_factory(cls, capacity=4, slot_size=64)
    name = q.__reduce__()[1][0]

    # Descriptor mismatches on a live valid segment.
    with pytest.raises((RuntimeError, ValueError), match="capacity mismatch"):
        cls._from_descriptor(name, 2, 64)
    with pytest.raises(
        (RuntimeError, ValueError),
        match=r"(capacity mismatch|smaller than expected)",
    ):
        cls._from_descriptor(name, 8, 64)
    with pytest.raises((RuntimeError, ValueError), match=r"(slot_size|record_size) mismatch"):
        cls._from_descriptor(name, 4, 32)
    with pytest.raises(
        (RuntimeError, ValueError),
        match=r"(mismatch|smaller than expected)",
    ):
        cls._from_descriptor(name, 4, 128)

    # Cross-class descriptor reuse.
    for other_cls in NATIVE_QUEUE_CLASSES:
        if other_cls is cls:
            continue
        with pytest.raises(
            (RuntimeError, ValueError),
            match=r"(queue type mismatch|smaller than expected)",
        ):
            other_cls._from_descriptor(name, 4, 64)

    # Undersized segment (exceeds even 64 KiB OS page rounding via capacity=128, size=1024).
    small_shm = shared_memory.SharedMemory(create=True, size=256)
    try:
        with pytest.raises((RuntimeError, ValueError, OSError), match="smaller than expected"):
            cls._from_descriptor(f"/{small_shm.name}", 128, 1024)
    finally:
        small_shm.close()
        small_shm.unlink()

    # Synthetic segment with corrupted header metadata fields.
    corrupt_shm = shared_memory.SharedMemory(create=True, size=4096)
    try:
        shm_name = f"/{corrupt_shm.name}"
        expected_flag = QUEUE_FLAGS[cls]

        # All zeros -> magic mismatch.
        corrupt_shm.buf[:24] = b"\x00" * 24
        with pytest.raises((RuntimeError, ValueError), match="magic mismatch"):
            cls._from_descriptor(shm_name, 4, 64)

        # Valid magic, wrong version.
        struct.pack_into("=QIIII", corrupt_shm.buf, 0, HEADER_MAGIC, 99, 4, 64, expected_flag)
        with pytest.raises((RuntimeError, ValueError), match="version mismatch"):
            cls._from_descriptor(shm_name, 4, 64)

        # Valid magic + version, wrong flags.
        struct.pack_into(
            "=QIIII",
            corrupt_shm.buf,
            0,
            HEADER_MAGIC,
            HEADER_VERSION,
            4,
            64,
            0xFF,
        )
        with pytest.raises((RuntimeError, ValueError), match="queue type mismatch"):
            cls._from_descriptor(shm_name, 4, 64)

        # Valid magic + version + flags, wrong capacity in header.
        struct.pack_into(
            "=QIIII",
            corrupt_shm.buf,
            0,
            HEADER_MAGIC,
            HEADER_VERSION,
            8,
            64,
            expected_flag,
        )
        with pytest.raises((RuntimeError, ValueError), match="capacity mismatch"):
            cls._from_descriptor(shm_name, 4, 64)

        # Valid magic + version + flags + capacity, wrong slot_size/record_size in header.
        struct.pack_into(
            "=QIIII",
            corrupt_shm.buf,
            0,
            HEADER_MAGIC,
            HEADER_VERSION,
            4,
            32,
            expected_flag,
        )
        with pytest.raises(
            (RuntimeError, ValueError),
            match=r"(slot_size|record_size) mismatch",
        ):
            cls._from_descriptor(shm_name, 4, 64)
    finally:
        corrupt_shm.close()
        corrupt_shm.unlink()
