"""Pickle protocol-5 object queue backed by shared-memory byte rings."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
import io
import math
from multiprocessing.reduction import ForkingPickler
import pickle
from queue import Empty
import struct
from types import TracebackType
from typing import Any, Literal, Self

from ._rust import Queue, SpscQueue

_OOB_FRAME_TAG = 0x01
_U64 = struct.Struct("<Q")


def _dump_parts(obj: Any) -> tuple[bytes, list[memoryview]]:
    buffers: list[memoryview] = []

    def _buffer_callback(pb: pickle.PickleBuffer) -> bool:
        try:
            raw = pb.raw()
        except BufferError:
            return True
        buffers.append(raw)
        return False

    try:
        data = pickle.dumps(obj, protocol=5, buffer_callback=_buffer_callback)
    except Exception:
        for buf in buffers:
            buf.release()
        raise
    return data, buffers


def _dump_parts_with_reductions(
    obj: Any,
    custom_reducers: Mapping[type[Any], Callable[[Any], Any]] | None = None,
) -> tuple[bytes, list[memoryview]]:
    buffers: list[memoryview] = []

    def _buffer_callback(pb: pickle.PickleBuffer) -> bool:
        try:
            raw = pb.raw()
        except BufferError:
            return True
        buffers.append(raw)
        return False

    buf = io.BytesIO()
    try:
        pickler = ForkingPickler(buf, 5, True, _buffer_callback)
        if custom_reducers:
            pickler.dispatch_table.update(custom_reducers)
        pickler.dump(obj)
        data = buf.getvalue()
    except Exception:
        for view in buffers:
            view.release()
        raise
    return data, buffers


def _pack_frame(data: bytes, buffers: list[memoryview]) -> bytes | bytearray:
    if not buffers:
        return data
    n = len(buffers)
    header_fmt = f"<BQ{n + 1}Q"
    header_size = struct.calcsize(header_fmt)
    lengths = [len(data), *(len(b) for b in buffers)]
    total_size = header_size + sum(lengths)
    frame = bytearray(total_size)
    struct.pack_into(header_fmt, frame, 0, _OOB_FRAME_TAG, n, *lengths)
    offset = header_size
    end = offset + len(data)
    frame[offset:end] = data
    offset = end
    for buf in buffers:
        end = offset + len(buf)
        frame[offset:end] = buf
        offset = end
    return frame


def _loads_from_buffer(mv: memoryview | bytes) -> Any:
    if len(mv) == 0:
        raise pickle.UnpicklingError("empty payload in ObjectQueue")
    first = mv[0]
    if first != _OOB_FRAME_TAG:
        return pickle.loads(mv)

    if len(mv) < 9:
        raise pickle.UnpicklingError("truncated out-of-band frame header")
    (n,) = _U64.unpack_from(mv, 1)
    if len(mv) < 17 or n > (len(mv) - 17) // 8:
        raise pickle.UnpicklingError("truncated out-of-band lengths table")
    lengths_fmt = f"<{n + 1}Q"
    header_end = 9 + struct.calcsize(lengths_fmt)
    if len(mv) < header_end:
        raise pickle.UnpicklingError("truncated out-of-band lengths table")
    lengths = struct.unpack_from(lengths_fmt, mv, 9)
    pickle_len = lengths[0]
    offset = header_end
    if pickle_len == 0:
        raise pickle.UnpicklingError("empty out-of-band pickle stream")
    if pickle_len > len(mv) - offset:
        raise pickle.UnpicklingError("truncated out-of-band pickle stream")
    pickle_end = offset + pickle_len

    view = mv if isinstance(mv, memoryview) else memoryview(mv)
    try:
        oob_buffers: list[bytearray] = []
        cur = pickle_end
        for blen in lengths[1:]:
            if blen > len(view) - cur:
                raise pickle.UnpicklingError("truncated out-of-band buffer payload")
            nxt = cur + blen
            buf_slice = view[cur:nxt]
            try:
                oob_buffers.append(bytearray(buf_slice))
            finally:
                buf_slice.release()
            cur = nxt
        if cur != len(view):
            raise pickle.UnpicklingError("corrupt out-of-band frame length")

        pickle_slice = view[offset:pickle_end]
        try:
            return pickle.loads(pickle_slice, buffers=oob_buffers)
        finally:
            pickle_slice.release()
    finally:
        if not isinstance(mv, memoryview):
            view.release()


def _validate_timeout(block: bool, timeout: float | None) -> None:
    if block and timeout is not None and (math.isnan(timeout) or timeout < 0.0):
        raise ValueError("timeout must be a non-negative number")


def _closed_error_with_sent(sent: int = 0) -> RuntimeError:
    err = RuntimeError("queue is closed")
    setattr(err, "sent", sent)
    return err


def _reconstruct_object_queue(
    raw_queue: Queue | SpscQueue,
    spsc: bool,
    reductions: bool = False,
) -> ObjectQueue:
    obj = ObjectQueue.__new__(ObjectQueue)
    obj._queue = raw_queue
    obj._spsc = spsc
    obj._pending_raw = None
    obj._reductions = reductions
    return obj


class ObjectQueue:
    """Arbitrary Python object IPC queue using pickle protocol 5 + shared memory.

    Objects are serialized via ``pickle.dumps`` (protocol 5) into intermediate
    bytes before copying into a shared-memory slot. Pure Python objects unpickle
    zero-copy from ``claim_get()``; objects exposing PEP 574 out-of-band
    ``PickleBuffer`` views (such as ``numpy.ndarray`` or ``PickleBuffer``) are
    framed alongside the pickle stream in the same slot and copied into owned
    ``bytearray`` buffers on receive so returned objects outlive the claimed
    slot. Only use with trusted processes, as unpickling untrusted data can
    execute arbitrary Python code.
    """

    __slots__ = ("_queue", "_spsc", "_pending_raw", "_reductions")

    def __init__(
        self,
        capacity: int = 512,
        slot_size: int = 65_536,
        *,
        spsc: bool = False,
        producer_claim_limit: int | None = None,
        reductions: bool = False,
    ) -> None:
        if spsc:
            if producer_claim_limit is not None:
                raise ValueError("producer_claim_limit is not supported when spsc=True")
            self._queue: Queue | SpscQueue = SpscQueue(capacity, slot_size)
        else:
            self._queue = Queue(capacity, slot_size, producer_claim_limit)
        self._spsc = bool(spsc)
        self._pending_raw: bytes | None = None
        self._reductions = bool(reductions)

    def __reduce__(
        self,
    ) -> tuple[Callable[..., ObjectQueue], tuple[Any, ...]]:
        return (_reconstruct_object_queue, (self._queue, self._spsc, self._reductions))

    @property
    def capacity(self) -> int:
        return self._queue.capacity

    @property
    def slot_size(self) -> int:
        return self._queue.slot_size

    @property
    def spsc(self) -> bool:
        return self._spsc

    @property
    def producer_claim_limit(self) -> int | None:
        if isinstance(self._queue, Queue):
            return self._queue.producer_claim_limit
        return None

    @property
    def reductions(self) -> bool:
        return self._reductions

    @property
    def closed(self) -> bool:
        return self._queue.closed

    def _serialize_item(self, obj: Any) -> tuple[bytes, list[memoryview], list[Any]]:
        if self._reductions:
            data, buffers = _dump_parts_with_reductions(obj)
            return data, buffers, []
        data, buffers = _dump_parts(obj)
        return data, buffers, []

    def put(
        self,
        obj: Any,
        block: bool = True,
        timeout: float | None = None,
    ) -> None:
        _validate_timeout(block, timeout)
        data, buffers, keepalive = self._serialize_item(obj)
        try:
            if not buffers:
                self._queue.put(data, block=block, timeout=timeout)
                return

            n = len(buffers)
            header_fmt = f"<BQ{n + 1}Q"
            header_size = struct.calcsize(header_fmt)
            lengths = [len(data), *(len(b) for b in buffers)]
            total_size = header_size + sum(lengths)
            if total_size > self._queue.slot_size:
                raise ValueError(
                    f"serialized object is {total_size} bytes, exceeding slot_size "
                    f"({self._queue.slot_size})"
                )

            if isinstance(self._queue, SpscQueue):
                with self._queue.claim_put(
                    total_size, block=block, timeout=timeout
                ) as dst:
                    struct.pack_into(
                        header_fmt, dst, 0, _OOB_FRAME_TAG, n, *lengths
                    )
                    offset = header_size
                    end = offset + len(data)
                    dst[offset:end] = data
                    offset = end
                    for buf in buffers:
                        end = offset + len(buf)
                        dst[offset:end] = buf
                        offset = end
            else:
                frame = _pack_frame(data, buffers)
                self._queue.put(frame, block=block, timeout=timeout)
        finally:
            for buf in buffers:
                buf.release()
            keepalive.clear()

    def put_nowait(self, obj: Any) -> None:
        self.put(obj, block=False)

    def get(self, block: bool = True, timeout: float | None = None) -> Any:
        _validate_timeout(block, timeout)
        if self._pending_raw is not None:
            raw = self._pending_raw
            self._pending_raw = None
            return _loads_from_buffer(raw)
        with self._queue.claim_get(block=block, timeout=timeout) as mv:
            return _loads_from_buffer(mv)

    def get_nowait(self) -> Any:
        return self.get(block=False)

    def put_many(
        self,
        items: Iterable[Any],
        block: bool = True,
        timeout: float | None = None,
    ) -> int:
        _validate_timeout(block, timeout)
        frames: list[bytes | bytearray] = []
        for obj in items:
            data, buffers, keepalive = self._serialize_item(obj)
            try:
                frames.append(_pack_frame(data, buffers))
            finally:
                for buf in buffers:
                    buf.release()
                keepalive.clear()
        if not frames:
            sent = self._queue.put_many(frames, block=block, timeout=timeout)
            if self._queue.closed:
                raise _closed_error_with_sent(0)
            return sent
        return self._queue.put_many(frames, block=block, timeout=timeout)

    def get_many(
        self,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[Any]:
        if max_messages <= 0:
            raise ValueError("max_messages must be greater than 0")
        _validate_timeout(block, timeout)

        results: list[Any] = []
        if self._pending_raw is not None:
            raw = self._pending_raw
            self._pending_raw = None
            results.append(_loads_from_buffer(raw))
        else:
            with self._queue.claim_get(block=block, timeout=timeout) as mv:
                results.append(_loads_from_buffer(mv))

        while len(results) < max_messages:
            try:
                claim = self._queue.claim_get(block=False)
            except (Empty, RuntimeError):
                break
            with claim as mv:
                try:
                    item = _loads_from_buffer(mv)
                except Exception:
                    self._pending_raw = bytes(mv)
                    break
                results.append(item)
        return results

    def qsize(self) -> int:
        return self._queue.qsize() + (1 if self._pending_raw is not None else 0)

    def empty(self) -> bool:
        return self._pending_raw is None and self._queue.empty()

    def full(self) -> bool:
        return self._queue.full()

    def close(self) -> None:
        self._queue.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc: BaseException | None = None,
        tb: TracebackType | None = None,
    ) -> Literal[False]:
        self.close()
        return False

