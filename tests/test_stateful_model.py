"""Hypothesis stateful model tests and buffer deserialization fuzzing."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
import ctypes
import ctypes.util
from dataclasses import dataclass
import gc
from pathlib import Path
import pickle
import queue as std_queue
import struct
from typing import Any

from hypothesis import example, given, settings, strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    precondition,
    rule,
    invariant,
    run_state_machine_as_test,
)
import pytest

from fast_multiprocessing import (
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SpscQueue,
)
from fast_multiprocessing._object_queue import (
    _OOB_FRAME_TAG,
    _dump_parts,
    _loads_from_buffer,
    _pack_frame,
)

NATIVE_QUEUE_CLASSES: tuple[type[Any], ...] = (
    Queue,
    SpscQueue,
    FixedQueue,
    FixedSpscQueue,
)
FIXED_QUEUE_CLASSES: tuple[type[Any], ...] = (FixedQueue, FixedSpscQueue)
SPSC_QUEUE_CLASSES: tuple[type[Any], ...] = (SpscQueue, FixedSpscQueue)

INLINE_BOUNDARY_BYTES = 65_536
DETACHED_BOUNDARY_BYTES = 65_537

_ADVERSARIAL_U64: tuple[int, ...] = (
    0,
    1,
    2,
    3,
    7,
    8,
    63,
    64,
    255,
    (1 << 31) - 1,
    1 << 31,
    (1 << 32) - 1,
    1 << 32,
    (1 << 61) - 1,
    (1 << 63) - 1,
    1 << 63,
    (1 << 64) - 2,
    (1 << 64) - 1,
)

_FAIL_TRANSIENT_DECODE = False


class _CancelClaimError(Exception):
    """Sentinel exception used to cancel an active slot claim via context exit."""


@dataclass(frozen=True)
class _LookaheadMarker:
    """Picklable payload whose __setstate__ can fail transiently for lookahead tests."""

    value: Any

    def __getstate__(self) -> dict[str, Any]:
        return {"value": self.value}

    def __setstate__(self, state: dict[str, Any]) -> None:
        if _FAIL_TRANSIENT_DECODE:
            raise ValueError("transient decode failure for _pending_raw lookahead")
        object.__setattr__(self, "value", state["value"])


@dataclass
class _OpenWriteClaim:
    claim: Any
    mv: memoryview
    payload: bytes
    dynamic: bool


@dataclass
class _OpenReadClaim:
    claim: Any
    expected: bytes
    pos: int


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


def _shm_name_for(queue: Any) -> str | None:
    try:
        args = queue.__reduce__()[1]
        if isinstance(queue, ObjectQueue):
            args = args[0].__reduce__()[1]
        name = args[0]
    except (AttributeError, IndexError, TypeError):
        return None
    return name if isinstance(name, str) and name.startswith("/") else None


def _unlink_shm_name(name: str | None) -> None:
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


def _make_payload(size: int, *, tag: int, seq: int) -> bytes:
    if size == 0:
        return b""
    seed_len = min(size, 251)
    seed_block = bytes(((tag + seq + i * 31) & 0xFF) for i in range(seed_len))
    repeats, rem = divmod(size, len(seed_block))
    raw = seed_block * repeats + seed_block[:rem]
    if size >= 4:
        return struct.pack("<I", seq & 0xFFFF_FFFF) + raw[4:]
    return raw


def _wrap_buffer(payload: bytes, container: str) -> Any:
    if container == "bytes":
        return payload
    if container == "bytearray":
        return bytearray(payload)
    backing = bytearray(b"__" + payload + b"__")
    return memoryview(backing)[2 : 2 + len(payload)]


def _assert_closed_error(exc: BaseException) -> None:
    assert isinstance(exc, RuntimeError)
    assert "closed" in str(exc).lower()


def _assert_active_claim_error(exc: BaseException, claim_name: str) -> None:
    assert isinstance(exc, RuntimeError)
    assert claim_name in str(exc)


class NativeQueueStateMachine(RuleBasedStateMachine):
    """Stateful model checking Queue, SpscQueue, FixedQueue, and FixedSpscQueue."""

    def __init__(self, queue_cls: type[Any] | None = None) -> None:
        super().__init__()
        self._fixed_queue_cls = queue_cls
        self.queue: Any = None
        self.queue_cls: type[Any] = Queue
        self.is_spsc = False
        self.is_fixed = False
        self.capacity = 0
        self.slot_size = 0
        self.producer_claim_limit: int | None = None
        self.model: deque[bytes] = deque()
        self.closed = False
        self.enq_pos = 0
        self.deq_pos = 0
        self.seq_counter = 0
        self.spsc_write_claim: _OpenWriteClaim | None = None
        self.spsc_read_claim: _OpenReadClaim | None = None
        self.mpmc_read_claims: list[_OpenReadClaim] = []
        self.mpmc_pinned_positions: set[int] = set()
        self._shm_name: str | None = None

    @initialize(
        fallback_cls=st.sampled_from(NATIVE_QUEUE_CLASSES),
        capacity_exp=st.integers(min_value=0, max_value=3),
        slot_size=st.sampled_from((1, 4, 16, 64, 512, 4096, INLINE_BOUNDARY_BYTES, DETACHED_BOUNDARY_BYTES)),
        claim_limit=st.sampled_from((None, 1, 2, 4)),
    )
    def init_queue(
        self,
        fallback_cls: type[Any],
        capacity_exp: int,
        slot_size: int,
        claim_limit: int | None,
    ) -> None:
        queue_cls = self._fixed_queue_cls or fallback_cls
        self.queue_cls = queue_cls
        self.is_spsc = queue_cls in SPSC_QUEUE_CLASSES
        self.is_fixed = queue_cls in FIXED_QUEUE_CLASSES

        capacity = 1 << capacity_exp
        if not self.is_spsc and capacity < 2:
            capacity = 2
        if slot_size > 4096 and capacity > 4:
            capacity = 4
        self.capacity = capacity
        self.slot_size = slot_size
        self.producer_claim_limit = None if self.is_spsc else claim_limit

        kwargs: dict[str, Any] = {}
        if not self.is_spsc:
            kwargs["producer_claim_limit"] = claim_limit
        if self.is_fixed:
            self.queue = queue_cls(capacity=capacity, record_size=slot_size, **kwargs)
        else:
            self.queue = queue_cls(capacity=capacity, slot_size=slot_size, **kwargs)

        self._shm_name = _shm_name_for(self.queue)
        self.model = deque()
        self.closed = False
        self.enq_pos = 0
        self.deq_pos = 0
        self.seq_counter = 0
        self.spsc_write_claim = None
        self.spsc_read_claim = None
        self.mpmc_read_claims = []
        self.mpmc_pinned_positions = set()

    def _free_slots(self) -> int:
        if self.is_spsc:
            return self.capacity - len(self.model)
        free = 0
        for offset in range(self.capacity):
            prev_pos = self.enq_pos + offset - self.capacity
            if prev_pos < self.deq_pos and prev_pos not in self.mpmc_pinned_positions:
                free += 1
            else:
                break
        return free

    def _next_payload(
        self,
        mode: str,
        raw_small: bytes,
        tag: int,
        container: str,
    ) -> tuple[Any, bytes]:
        if self.is_fixed:
            target_len = self.slot_size
        elif mode == "empty":
            target_len = 0
        elif mode == "small":
            target_len = min(len(raw_small), self.slot_size)
        elif mode == "medium":
            target_len = min(self.slot_size, 1 + ((tag * 17) % min(self.slot_size, 4096)))
        elif mode == "inline_boundary":
            target_len = min(self.slot_size, INLINE_BOUNDARY_BYTES)
        elif mode == "detached_boundary":
            target_len = (
                min(self.slot_size, DETACHED_BOUNDARY_BYTES)
                if self.slot_size >= DETACHED_BOUNDARY_BYTES
                else self.slot_size
            )
        else:
            target_len = self.slot_size

        seq = self.seq_counter
        self.seq_counter += 1
        if mode == "small" and not self.is_fixed and target_len == len(raw_small):
            raw_bytes = raw_small[:target_len]
        else:
            raw_bytes = _make_payload(target_len, tag=tag, seq=seq)
        return _wrap_buffer(raw_bytes, container), raw_bytes

    def _release_read_claim(self, open_claim: _OpenReadClaim) -> None:
        if self.is_spsc:
            popped = self.model.popleft()
            assert popped == open_claim.expected
            self.deq_pos += 1
            self.spsc_read_claim = None
        else:
            self.mpmc_pinned_positions.remove(open_claim.pos)

    @rule(
        mode=st.sampled_from(
            ("empty", "small", "medium", "inline_boundary", "detached_boundary", "exact_slot")
        ),
        raw_small=st.binary(max_size=64),
        tag=st.integers(min_value=0, max_value=250),
        container=st.sampled_from(("bytes", "bytearray", "memoryview")),
        use_timeout_zero=st.booleans(),
    )
    def put_item(
        self,
        mode: str,
        raw_small: bytes,
        tag: int,
        container: str,
        use_timeout_zero: bool,
    ) -> None:
        obj, expected = self._next_payload(mode, raw_small, tag, container)

        def call_put() -> None:
            if use_timeout_zero:
                self.queue.put(obj, block=True, timeout=0.0)
            else:
                self.queue.put_nowait(obj)

        if self.is_spsc and self.spsc_write_claim is not None:
            with pytest.raises(RuntimeError) as exc_info:
                call_put()
            _assert_active_claim_error(exc_info.value, "claim_put")
            return
        if self.closed:
            with pytest.raises(RuntimeError) as exc_info:
                call_put()
            _assert_closed_error(exc_info.value)
            return
        if self._free_slots() == 0:
            with pytest.raises(std_queue.Full):
                call_put()
            return

        call_put()
        self.model.append(expected)
        self.enq_pos += 1

    @rule(too_large=st.booleans())
    def put_invalid_payload_size(self, too_large: bool) -> None:
        if self.is_fixed and not too_large and self.slot_size > 1:
            bad_len = self.slot_size - 1
        else:
            bad_len = self.slot_size + 1
        bad = b"x" * bad_len

        if self.is_spsc and self.spsc_write_claim is not None:
            with pytest.raises(RuntimeError) as exc_info:
                self.queue.put_nowait(bad)
            _assert_active_claim_error(exc_info.value, "claim_put")
            return

        with pytest.raises(ValueError):
            self.queue.put_nowait(bad)

    @rule(use_timeout_zero=st.booleans())
    def get_item(self, use_timeout_zero: bool) -> None:
        def call_get() -> bytes:
            if use_timeout_zero:
                return self.queue.get(block=True, timeout=0.0)
            return self.queue.get_nowait()

        if self.is_spsc and self.spsc_read_claim is not None:
            with pytest.raises(RuntimeError) as exc_info:
                call_get()
            _assert_active_claim_error(exc_info.value, "claim_get")
            return
        if not self.model:
            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    call_get()
                _assert_closed_error(exc_info.value)
            else:
                with pytest.raises(std_queue.Empty):
                    call_get()
            return

        got = call_get()
        assert type(got) is bytes
        expected = self.model.popleft()
        assert got == expected
        self.deq_pos += 1

    @rule(
        count=st.integers(min_value=0, max_value=17),
        mode=st.sampled_from(("empty", "small", "medium", "detached_boundary", "exact_slot")),
        raw_small=st.binary(max_size=64),
        tag=st.integers(min_value=0, max_value=250),
        container=st.sampled_from(("bytes", "bytearray", "memoryview")),
        batch_kind=st.sampled_from(("list", "tuple", "gen")),
        repeated=st.booleans(),
        use_timeout_zero=st.booleans(),
    )
    def put_many_items(
        self,
        count: int,
        mode: str,
        raw_small: bytes,
        tag: int,
        container: str,
        batch_kind: str,
        repeated: bool,
        use_timeout_zero: bool,
    ) -> None:
        # Keep batch sizes compact for >4KiB slots so memory usage stays modest.
        max_batch = 6 if self.slot_size > 4096 else 17
        batch_len = min(count, max_batch)

        if batch_len == 0:
            raw_items: list[Any] = []
            expected_list: list[bytes] = []
        elif repeated:
            obj, expected = self._next_payload(mode, raw_small, tag, container)
            raw_items = [obj] * batch_len
            expected_list = [expected] * batch_len
        else:
            raw_items = []
            expected_list = []
            for idx in range(batch_len):
                obj, expected = self._next_payload(mode, raw_small, (tag + idx) & 0xFF, container)
                raw_items.append(obj)
                expected_list.append(expected)

        if batch_kind == "tuple":
            messages: Any = tuple(raw_items)
        elif batch_kind == "gen":
            messages = (item for item in raw_items)
        else:
            messages = raw_items

        def call_put_many() -> int:
            if use_timeout_zero:
                return self.queue.put_many(messages, block=True, timeout=0.0)
            return self.queue.put_many(messages, block=False)

        if self.is_spsc and self.spsc_write_claim is not None:
            with pytest.raises(RuntimeError) as exc_info:
                call_put_many()
            _assert_active_claim_error(exc_info.value, "claim_put")
            return

        if batch_len == 0:
            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    call_put_many()
                _assert_closed_error(exc_info.value)
                assert getattr(exc_info.value, "sent", None) == 0
            else:
                assert call_put_many() == 0
            return

        if self.closed:
            with pytest.raises(RuntimeError) as exc_info:
                call_put_many()
            _assert_closed_error(exc_info.value)
            assert getattr(exc_info.value, "sent", None) == 0
            return

        free = self._free_slots()
        if free == 0:
            with pytest.raises(std_queue.Full) as exc_info:
                call_put_many()
            assert getattr(exc_info.value, "sent", None) == 0
            return

        if batch_len <= free:
            sent = call_put_many()
            assert sent == batch_len
            self.model.extend(expected_list)
            self.enq_pos += batch_len
            return

        if not use_timeout_zero:
            sent = call_put_many()
            assert sent == free
            self.model.extend(expected_list[:free])
            self.enq_pos += free
            return

        with pytest.raises(std_queue.Full) as exc_info:
            call_put_many()
        assert getattr(exc_info.value, "sent", None) == free
        self.model.extend(expected_list[:free])
        self.enq_pos += free

    @rule(
        raw_max=st.integers(min_value=1, max_value=16),
        use_timeout_zero=st.booleans(),
    )
    def get_many_items(self, raw_max: int, use_timeout_zero: bool) -> None:
        max_messages = 1 + ((raw_max - 1) % (self.capacity + 4))

        def call_get_many() -> list[bytes]:
            if use_timeout_zero:
                return self.queue.get_many(max_messages, block=True, timeout=0.0)
            return self.queue.get_many(max_messages, block=False)

        if self.is_spsc and self.spsc_read_claim is not None:
            with pytest.raises(RuntimeError) as exc_info:
                call_get_many()
            _assert_active_claim_error(exc_info.value, "claim_get")
            return

        if not self.model:
            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    call_get_many()
                _assert_closed_error(exc_info.value)
            else:
                with pytest.raises(std_queue.Empty):
                    call_get_many()
            return

        expected_count = min(max_messages, len(self.model))
        got = call_get_many()
        assert len(got) == expected_count
        for item in got:
            assert type(item) is bytes
            assert item == self.model.popleft()
        self.deq_pos += expected_count

    @precondition(lambda self: self.is_spsc and self.spsc_write_claim is None)
    @rule(
        use_none_len=st.booleans(),
        use_timeout_zero=st.booleans(),
        mode=st.sampled_from(("empty", "small", "medium", "detached_boundary", "exact_slot")),
        raw_small=st.binary(max_size=64),
        tag=st.integers(min_value=0, max_value=250),
    )
    def begin_claim_put(
        self,
        use_none_len: bool,
        use_timeout_zero: bool,
        mode: str,
        raw_small: bytes,
        tag: int,
    ) -> None:
        _, payload = self._next_payload(mode, raw_small, tag, "bytes")
        length_arg: int | None = None if use_none_len else len(payload)

        def acquire() -> Any:
            if use_timeout_zero:
                return self.queue.claim_put(length_arg, block=True, timeout=0.0)
            return self.queue.claim_put(length_arg, block=False)

        if self.closed:
            with pytest.raises(RuntimeError) as exc_info:
                acquire()
            _assert_closed_error(exc_info.value)
            return
        if self._free_slots() == 0:
            with pytest.raises(std_queue.Full):
                acquire()
            return

        claim = acquire()
        mv = claim.__enter__()
        assert isinstance(mv, memoryview)
        assert not mv.readonly
        expected_view_len = self.slot_size if length_arg is None else length_arg
        assert len(mv) == expected_view_len
        assert claim.slot_size == self.slot_size
        mv[: len(payload)] = payload
        self.spsc_write_claim = _OpenWriteClaim(
            claim=claim,
            mv=mv,
            payload=payload,
            dynamic=(not self.is_fixed and use_none_len),
        )

    @precondition(lambda self: self.spsc_write_claim is not None)
    @rule()
    def commit_claim_put(self) -> None:
        open_claim = self.spsc_write_claim
        assert open_claim is not None
        self.spsc_write_claim = None

        if open_claim.dynamic:
            open_claim.claim.commit(len(open_claim.payload))
            assert open_claim.claim.nbytes == len(open_claim.payload)

        if self.closed:
            with pytest.raises(RuntimeError) as exc_info:
                open_claim.claim.__exit__(None, None, None)
            _assert_closed_error(exc_info.value)
        else:
            res = open_claim.claim.__exit__(None, None, None)
            assert res is False
            self.model.append(open_claim.payload)
            self.enq_pos += 1

        with pytest.raises(ValueError):
            open_claim.mv.tobytes()

    @precondition(lambda self: self.spsc_write_claim is not None)
    @rule(cancel_mode=st.sampled_from(("abort", "exception", "missing_commit")))
    def cancel_claim_put(self, cancel_mode: str) -> None:
        open_claim = self.spsc_write_claim
        assert open_claim is not None
        self.spsc_write_claim = None

        if cancel_mode == "exception":
            res = open_claim.claim.__exit__(
                _CancelClaimError,
                _CancelClaimError("cancel claim_put"),
                None,
            )
            assert res is False
        elif cancel_mode == "missing_commit" and open_claim.dynamic:
            with pytest.raises(ValueError):
                open_claim.claim.__exit__(None, None, None)
        else:
            open_claim.claim.abort()
            res = open_claim.claim.__exit__(None, None, None)
            assert res is False

        with pytest.raises(ValueError):
            open_claim.mv.tobytes()

    @precondition(lambda self: self.is_spsc and self.spsc_write_claim is None)
    @rule()
    def unentered_claim_put_cancel(self) -> None:
        if self.closed:
            with pytest.raises(RuntimeError) as exc_info:
                self.queue.claim_put(None, block=False)
            _assert_closed_error(exc_info.value)
            return
        if self._free_slots() == 0:
            with pytest.raises(std_queue.Full):
                self.queue.claim_put(None, block=False)
            return

        claim = self.queue.claim_put(None, block=False)
        try:
            with pytest.raises(RuntimeError) as exc_info:
                self.queue.claim_put(None, block=False)
            _assert_active_claim_error(exc_info.value, "claim_put")
        finally:
            claim.abort()

    @rule(use_timeout_zero=st.booleans())
    def begin_claim_get(self, use_timeout_zero: bool) -> None:
        def acquire() -> Any:
            if use_timeout_zero:
                return self.queue.claim_get(block=True, timeout=0.0)
            return self.queue.claim_get(block=False)

        if self.is_spsc and self.spsc_read_claim is not None:
            with pytest.raises(RuntimeError) as exc_info:
                acquire()
            _assert_active_claim_error(exc_info.value, "claim_get")
            return

        if not self.model:
            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    acquire()
                _assert_closed_error(exc_info.value)
            else:
                with pytest.raises(std_queue.Empty):
                    acquire()
            return

        claim = acquire()
        if self.is_spsc:
            expected = self.model[0]
            assert len(claim) == len(expected)
            assert claim.nbytes == len(expected)
            self.spsc_read_claim = _OpenReadClaim(claim=claim, expected=expected, pos=self.deq_pos)
        else:
            expected = self.model.popleft()
            assert len(claim) == len(expected)
            assert claim.nbytes == len(expected)
            pos = self.deq_pos
            self.deq_pos += 1
            self.mpmc_pinned_positions.add(pos)
            self.mpmc_read_claims.append(_OpenReadClaim(claim=claim, expected=expected, pos=pos))

    def _pop_open_read_claim(self, choice: int) -> _OpenReadClaim:
        if self.is_spsc:
            open_claim = self.spsc_read_claim
            assert open_claim is not None
            return open_claim
        idx = choice % len(self.mpmc_read_claims)
        return self.mpmc_read_claims.pop(idx)

    @precondition(lambda self: self.spsc_read_claim is not None or bool(self.mpmc_read_claims))
    @rule(choice=st.integers(min_value=0, max_value=64))
    def commit_claim_get(self, choice: int) -> None:
        open_claim = self._pop_open_read_claim(choice)
        mv = open_claim.claim.__enter__()
        assert isinstance(mv, memoryview)
        assert mv.readonly
        assert len(mv) == len(open_claim.expected)
        assert bytes(mv) == open_claim.expected
        res = open_claim.claim.__exit__(None, None, None)
        assert res is False
        with pytest.raises(ValueError):
            mv.tobytes()
        self._release_read_claim(open_claim)

    @precondition(lambda self: self.spsc_read_claim is not None or bool(self.mpmc_read_claims))
    @rule(
        choice=st.integers(min_value=0, max_value=64),
        cancel_mode=st.sampled_from(("exception", "release_direct", "leaked_subview")),
    )
    def cancel_claim_get(self, choice: int, cancel_mode: str) -> None:
        open_claim = self._pop_open_read_claim(choice)

        if cancel_mode == "exception":
            mv = open_claim.claim.__enter__()
            assert bytes(mv) == open_claim.expected
            res = open_claim.claim.__exit__(
                _CancelClaimError,
                _CancelClaimError("cancel claim_get"),
                None,
            )
            assert res is False
            with pytest.raises(ValueError):
                mv.tobytes()
        elif cancel_mode == "leaked_subview" and len(open_claim.expected) >= 1:
            mv = open_claim.claim.__enter__()
            sub = mv[:1]
            with pytest.raises(BufferError):
                open_claim.claim.__exit__(None, None, None)
            assert bytes(sub) == open_claim.expected[:1]
            if self.is_spsc:
                assert self.queue.qsize() == len(self.model)
            sub.release()
            open_claim.claim.release()
        else:
            open_claim.claim.release()

        self._release_read_claim(open_claim)

    @rule()
    def close_queue(self) -> None:
        self.queue.close()
        self.closed = True

    @invariant()
    def queue_invariants_hold(self) -> None:
        assert self.queue is not None
        assert self.queue.closed is self.closed
        assert self.queue.capacity == self.capacity
        assert self.queue.slot_size == self.slot_size
        if self.is_fixed:
            assert self.queue.record_size == self.slot_size
        if not self.is_spsc:
            assert self.queue.producer_claim_limit == self.producer_claim_limit
        assert self.queue.qsize() == len(self.model)
        assert self.queue.empty() is (len(self.model) == 0)
        assert self.queue.full() is (len(self.model) == self.capacity)

    def teardown(self) -> None:
        if self.spsc_write_claim is not None:
            try:
                self.spsc_write_claim.mv.release()
            except Exception:
                pass
            try:
                self.spsc_write_claim.claim.abort()
                self.spsc_write_claim.claim.__exit__(None, None, None)
            except Exception:
                pass
            self.spsc_write_claim = None

        if self.spsc_read_claim is not None:
            try:
                self.spsc_read_claim.claim.release()
            except Exception:
                pass
            self.spsc_read_claim = None

        for open_claim in self.mpmc_read_claims:
            try:
                open_claim.claim.release()
            except Exception:
                pass
        self.mpmc_read_claims.clear()
        self.mpmc_pinned_positions.clear()

        if self.queue is not None:
            try:
                self.queue.close()
            except Exception:
                pass
            self.queue = None

        gc.collect()
        _unlink_shm_name(self._shm_name)
        self._shm_name = None


@st.composite
def _object_spec_strategy(draw: st.DrawFn, *, allow_marker: bool = True) -> Any:
    mv1d_ro = st.builds(lambda b: ("mv1d_ro", b), st.binary(max_size=32))
    mv1d_rw = st.builds(
        lambda b, lpad, rpad: ("mv1d_rw", b, lpad, rpad),
        st.binary(max_size=32),
        st.integers(min_value=0, max_value=4),
        st.integers(min_value=0, max_value=4),
    )
    leaves = st.one_of(
        st.builds(lambda v: ("int", v), st.integers(min_value=-(1 << 65), max_value=(1 << 65))),
        st.builds(lambda s: ("str", s), st.text(max_size=16)),
        st.builds(lambda b: ("bytes", b), st.binary(max_size=32)),
        st.builds(lambda b: ("bytearray", b), st.binary(max_size=32)),
        mv1d_ro,
        mv1d_rw,
    )

    def _extend(children: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
        tuples_st = st.builds(lambda items: ("tuple", tuple(items)), st.lists(children, max_size=3))
        lists_st = st.builds(lambda items: ("list", tuple(items)), st.lists(children, max_size=3))
        dicts_st = st.builds(
            lambda pairs: ("dict", tuple(pairs)),
            st.lists(
                st.tuples(
                    st.one_of(st.text(max_size=8), st.integers(min_value=-100, max_value=100)),
                    children,
                ),
                max_size=3,
            ).map(lambda pairs: list({k: v for k, v in pairs}.items())),
        )
        return st.one_of(tuples_st, lists_st, dicts_st)

    spec = draw(st.recursive(leaves, _extend, max_leaves=6))
    if allow_marker and draw(st.integers(min_value=0, max_value=5)) == 0:
        return ("marker", spec)
    return spec


def _materialize_spec(
    spec: Any,
    cleanup: tuple[list[pickle.PickleBuffer], list[memoryview]] | None = None,
) -> Any:
    tag = spec[0]
    if tag in ("int", "str", "bytes"):
        return spec[1]
    if tag == "bytearray":
        return bytearray(spec[1])
    if tag == "mv1d_ro":
        mv = memoryview(spec[1])
        pb = pickle.PickleBuffer(mv)
        if cleanup is not None:
            cleanup[0].append(pb)
            cleanup[1].append(mv)
        return pb
    if tag == "mv1d_rw":
        _, payload, lpad, rpad = spec
        buf = bytearray(lpad) + bytearray(payload) + bytearray(rpad)
        base_mv = memoryview(buf)
        mv = base_mv[lpad : lpad + len(payload)]
        pb = pickle.PickleBuffer(mv)
        if cleanup is not None:
            cleanup[0].append(pb)
            cleanup[1].extend((mv, base_mv))
        return pb
    if tag == "tuple":
        return tuple(_materialize_spec(item, cleanup=cleanup) for item in spec[1])
    if tag == "list":
        return [_materialize_spec(item, cleanup=cleanup) for item in spec[1]]
    if tag == "dict":
        return {k: _materialize_spec(v, cleanup=cleanup) for k, v in spec[1]}
    if tag == "marker":
        return _LookaheadMarker(_materialize_spec(spec[1], cleanup=cleanup))
    raise AssertionError(f"unknown spec tag: {tag}")


def _release_materialized(cleanup: tuple[list[pickle.PickleBuffer], list[memoryview]]) -> None:
    pbs, mvs = cleanup
    for pb in pbs:
        pb.release()
    for mv in mvs:
        mv.release()


def _assert_matches_spec(got: Any, spec: Any) -> None:
    tag = spec[0]
    if tag == "int":
        assert type(got) is int and got == spec[1]
    elif tag == "str":
        assert type(got) is str and got == spec[1]
    elif tag == "bytes":
        assert type(got) is bytes and got == spec[1]
    elif tag == "bytearray":
        assert type(got) is bytearray and bytes(got) == spec[1]
    elif tag == "mv1d_ro":
        assert isinstance(got, memoryview)
        assert got.ndim == 1
        assert got.readonly
        assert got.tobytes() == spec[1]
    elif tag == "mv1d_rw":
        assert isinstance(got, bytearray)
        assert bytes(got) == spec[1]
    elif tag == "tuple":
        assert type(got) is tuple and len(got) == len(spec[1])
        for item_got, item_spec in zip(got, spec[1], strict=True):
            _assert_matches_spec(item_got, item_spec)
    elif tag == "list":
        assert type(got) is list and len(got) == len(spec[1])
        for item_got, item_spec in zip(got, spec[1], strict=True):
            _assert_matches_spec(item_got, item_spec)
    elif tag == "dict":
        assert type(got) is dict and len(got) == len(spec[1])
        expected_map = dict(spec[1])
        assert set(got.keys()) == set(expected_map.keys())
        for key, item_spec in spec[1]:
            _assert_matches_spec(got[key], item_spec)
    elif tag == "marker":
        assert isinstance(got, _LookaheadMarker)
        _assert_matches_spec(got.value, spec[1])
    else:
        raise AssertionError(f"unknown spec tag: {tag}")


def _contains_marker_spec(spec: Any) -> bool:
    tag = spec[0]
    if tag == "marker":
        return True
    if tag in ("tuple", "list"):
        return any(_contains_marker_spec(item) for item in spec[1])
    if tag == "dict":
        return any(_contains_marker_spec(v) for _, v in spec[1])
    return False


class ObjectQueueStateMachine(RuleBasedStateMachine):
    """Stateful model checking ObjectQueue FIFO, OOB buffers, _pending_raw, and closing."""

    def __init__(self, spsc: bool | None = None) -> None:
        super().__init__()
        self._fixed_spsc = spsc
        self.queue: ObjectQueue | None = None
        self.spsc = False
        self.capacity = 0
        self.slot_size = 0
        self.producer_claim_limit: int | None = None
        self.model: deque[Any] = deque()
        self.closed = False
        self.has_pending_raw = False
        self._shm_name: str | None = None

    @initialize(
        fallback_spsc=st.booleans(),
        capacity_exp=st.integers(min_value=0, max_value=3),
        slot_size=st.sampled_from((1024, 4096, 16_384)),
        claim_limit=st.sampled_from((None, 1, 2)),
    )
    def init_queue(
        self,
        fallback_spsc: bool,
        capacity_exp: int,
        slot_size: int,
        claim_limit: int | None,
    ) -> None:
        spsc = self._fixed_spsc if self._fixed_spsc is not None else fallback_spsc
        capacity = 1 << capacity_exp
        if not spsc and capacity < 2:
            capacity = 2
        self.spsc = spsc
        self.capacity = capacity
        self.slot_size = slot_size
        self.producer_claim_limit = None if spsc else claim_limit
        self.queue = ObjectQueue(
            capacity=capacity,
            slot_size=slot_size,
            spsc=spsc,
            producer_claim_limit=None if spsc else claim_limit,
        )
        self._shm_name = _shm_name_for(self.queue)
        self.model = deque()
        self.closed = False
        self.has_pending_raw = False

    def _underlying_qsize(self) -> int:
        return len(self.model) - (1 if self.has_pending_raw else 0)

    def _free_slots(self) -> int:
        return self.capacity - self._underlying_qsize()

    @rule(
        spec=_object_spec_strategy(),
        use_timeout_zero=st.booleans(),
        use_nowait=st.booleans(),
    )
    def put_item(self, spec: Any, use_timeout_zero: bool, use_nowait: bool) -> None:
        assert self.queue is not None
        cleanup: tuple[list[pickle.PickleBuffer], list[memoryview]] = ([], [])
        try:
            obj = _materialize_spec(spec, cleanup=cleanup)

            def call_put() -> None:
                if use_timeout_zero:
                    self.queue.put(obj, block=True, timeout=0.0)  # type: ignore[union-attr]
                elif use_nowait:
                    self.queue.put_nowait(obj)  # type: ignore[union-attr]
                else:
                    self.queue.put(obj, block=False)  # type: ignore[union-attr]

            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    call_put()
                _assert_closed_error(exc_info.value)
                return
            if self._free_slots() == 0:
                with pytest.raises(std_queue.Full):
                    call_put()
                return

            call_put()
            self.model.append(spec)
        finally:
            _release_materialized(cleanup)

    @rule(use_timeout_zero=st.booleans(), use_nowait=st.booleans())
    def get_item(self, use_timeout_zero: bool, use_nowait: bool) -> None:
        assert self.queue is not None

        def call_get() -> Any:
            if use_timeout_zero:
                return self.queue.get(block=True, timeout=0.0)  # type: ignore[union-attr]
            if use_nowait:
                return self.queue.get_nowait()  # type: ignore[union-attr]
            return self.queue.get(block=False)  # type: ignore[union-attr]

        if not self.model:
            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    call_get()
                _assert_closed_error(exc_info.value)
            else:
                with pytest.raises(std_queue.Empty):
                    call_get()
            return

        got = call_get()
        expected_spec = self.model.popleft()
        self.has_pending_raw = False
        _assert_matches_spec(got, expected_spec)

    @rule(
        specs=st.lists(_object_spec_strategy(), min_size=0, max_size=10),
        batch_kind=st.sampled_from(("list", "tuple", "gen")),
        repeated=st.booleans(),
        use_timeout_zero=st.booleans(),
    )
    def put_many_items(
        self,
        specs: list[Any],
        batch_kind: str,
        repeated: bool,
        use_timeout_zero: bool,
    ) -> None:
        assert self.queue is not None
        if specs and repeated:
            specs_to_send = [specs[0]] * len(specs)
        else:
            specs_to_send = list(specs)

        cleanup: tuple[list[pickle.PickleBuffer], list[memoryview]] = ([], [])
        try:
            materialized = [_materialize_spec(s, cleanup=cleanup) for s in specs_to_send]
            if batch_kind == "tuple":
                items_arg: Any = tuple(materialized)
            elif batch_kind == "gen":
                items_arg = (item for item in materialized)
            else:
                items_arg = materialized

            def call_put_many() -> int:
                if use_timeout_zero:
                    return self.queue.put_many(items_arg, block=True, timeout=0.0)  # type: ignore[union-attr]
                return self.queue.put_many(items_arg, block=False)  # type: ignore[union-attr]

            if not specs_to_send:
                if self.closed:
                    with pytest.raises(RuntimeError) as exc_info:
                        call_put_many()
                    _assert_closed_error(exc_info.value)
                    assert getattr(exc_info.value, "sent", None) == 0
                else:
                    assert call_put_many() == 0
                return

            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    call_put_many()
                _assert_closed_error(exc_info.value)
                assert getattr(exc_info.value, "sent", None) == 0
                return

            free = self._free_slots()
            if free == 0:
                with pytest.raises(std_queue.Full) as exc_info:
                    call_put_many()
                assert getattr(exc_info.value, "sent", None) == 0
                return

            if len(specs_to_send) <= free:
                sent = call_put_many()
                assert sent == len(specs_to_send)
                self.model.extend(specs_to_send)
                return

            if not use_timeout_zero:
                sent = call_put_many()
                assert sent == free
                self.model.extend(specs_to_send[:free])
                return

            with pytest.raises(std_queue.Full) as exc_info:
                call_put_many()
            assert getattr(exc_info.value, "sent", None) == free
            self.model.extend(specs_to_send[:free])
        finally:
            _release_materialized(cleanup)

    @rule(
        raw_max=st.integers(min_value=1, max_value=12),
        use_timeout_zero=st.booleans(),
    )
    def get_many_items(self, raw_max: int, use_timeout_zero: bool) -> None:
        assert self.queue is not None
        max_messages = 1 + ((raw_max - 1) % (self.capacity + 4))

        def call_get_many() -> list[Any]:
            if use_timeout_zero:
                return self.queue.get_many(max_messages, block=True, timeout=0.0)  # type: ignore[union-attr]
            return self.queue.get_many(max_messages, block=False)  # type: ignore[union-attr]

        if not self.model:
            if self.closed:
                with pytest.raises(RuntimeError) as exc_info:
                    call_get_many()
                _assert_closed_error(exc_info.value)
            else:
                with pytest.raises(std_queue.Empty):
                    call_get_many()
            return

        expected_count = min(max_messages, len(self.model))
        got = call_get_many()
        self.has_pending_raw = False
        assert len(got) == expected_count
        for item in got:
            _assert_matches_spec(item, self.model.popleft())

    @precondition(
        lambda self: (
            not self.has_pending_raw
            and (not self.model or not _contains_marker_spec(self.model[0]))
            and (
                any(_contains_marker_spec(item) for item in list(self.model)[1:])
                or (
                    not self.closed
                    and self._free_slots() >= (2 if not self.model else 1)
                )
            )
        )
    )
    @rule(
        head_spec=_object_spec_strategy(allow_marker=False),
        marker_inner_spec=_object_spec_strategy(allow_marker=False),
        tail_spec=_object_spec_strategy(allow_marker=False),
        include_tail=st.booleans(),
    )
    def trigger_pending_raw_lookahead(
        self,
        head_spec: Any,
        marker_inner_spec: Any,
        tail_spec: Any,
        include_tail: bool,
    ) -> None:
        """Populate _pending_raw via a transient decode error on lookahead item k >= 1."""
        assert self.queue is not None
        global _FAIL_TRANSIENT_DECODE

        cleanup: tuple[list[pickle.PickleBuffer], list[memoryview]] = ([], [])
        try:
            items_list = list(self.model)
            marker_idx = next(
                (idx for idx in range(1, len(items_list)) if _contains_marker_spec(items_list[idx])),
                None,
            )
            if marker_idx is None:
                assert not self.closed
                if not self.model:
                    self.queue.put_nowait(_materialize_spec(head_spec, cleanup=cleanup))
                    self.model.append(head_spec)
                marker_spec = ("marker", marker_inner_spec)
                self.queue.put_nowait(_materialize_spec(marker_spec, cleanup=cleanup))
                self.model.append(marker_spec)
                if include_tail and self._free_slots() >= 1:
                    self.queue.put_nowait(_materialize_spec(tail_spec, cleanup=cleanup))
                    self.model.append(tail_spec)
                items_list = list(self.model)
                marker_idx = next(
                    idx for idx in range(1, len(items_list)) if _contains_marker_spec(items_list[idx])
                )

            _FAIL_TRANSIENT_DECODE = True
            try:
                got = self.queue.get_many(len(self.model), block=False)
            finally:
                _FAIL_TRANSIENT_DECODE = False

            assert len(got) == marker_idx
            for item in got:
                _assert_matches_spec(item, self.model.popleft())
            assert self.queue._pending_raw is not None
            self.has_pending_raw = True
        finally:
            _release_materialized(cleanup)

    @rule()
    def close_queue(self) -> None:
        assert self.queue is not None
        self.queue.close()
        self.closed = True

    @invariant()
    def queue_invariants_hold(self) -> None:
        assert self.queue is not None
        assert self.queue.closed is self.closed
        assert self.queue.capacity == self.capacity
        assert self.queue.slot_size == self.slot_size
        assert self.queue.spsc is self.spsc
        assert self.queue.producer_claim_limit == self.producer_claim_limit
        assert (self.queue._pending_raw is not None) is self.has_pending_raw
        assert self.queue.qsize() == len(self.model)
        assert self.queue.empty() is (len(self.model) == 0)
        assert self.queue.full() is (self._underlying_qsize() == self.capacity)

    def teardown(self) -> None:
        global _FAIL_TRANSIENT_DECODE
        _FAIL_TRANSIENT_DECODE = False
        if self.queue is not None:
            try:
                self.queue.close()
            except Exception:
                pass
            self.queue = None
        gc.collect()
        _unlink_shm_name(self._shm_name)
        self._shm_name = None


@pytest.mark.parametrize("queue_cls", NATIVE_QUEUE_CLASSES, ids=lambda cls: cls.__name__)
def test_native_queue_state_machine(queue_cls: type[Any]) -> None:
    """Run Hypothesis stateful verification against each native queue class."""
    run_state_machine_as_test(
        lambda: NativeQueueStateMachine(queue_cls=queue_cls),
        settings=settings(deadline=None),
    )


@pytest.mark.parametrize("spsc", (False, True), ids=("mpmc", "spsc"))
def test_object_queue_state_machine(spsc: bool) -> None:
    """Run Hypothesis stateful verification against MPMC and SPSC ObjectQueue."""
    run_state_machine_as_test(
        lambda: ObjectQueueStateMachine(spsc=spsc),
        settings=settings(deadline=None),
    )


def _assert_loads_validation_only(payload: bytes | memoryview) -> Any:
    try:
        return _loads_from_buffer(payload)
    except (OverflowError, MemoryError, struct.error) as exc:
        raise AssertionError(
            f"_loads_from_buffer raised disallowed exception {type(exc).__name__}: {exc}"
        ) from exc
    except (pickle.UnpicklingError, EOFError, ValueError, TypeError):
        return None


@settings(deadline=None)
@given(
    data=st.binary(max_size=512),
    n_val=st.one_of(
        st.sampled_from(_ADVERSARIAL_U64),
        st.integers(min_value=0, max_value=(1 << 64) - 1),
    ),
    bogus_len=st.one_of(
        st.sampled_from(_ADVERSARIAL_U64),
        st.integers(min_value=0, max_value=(1 << 64) - 1),
    ),
    cut=st.integers(min_value=0, max_value=128),
)
@example(data=b"", n_val=0, bogus_len=0, cut=0)
@example(data=b"\x01", n_val=(1 << 64) - 1, bogus_len=(1 << 64) - 1, cut=1)
@example(data=b"\x00" * 32, n_val=(1 << 63), bogus_len=(1 << 64) - 1, cut=9)
def test_loads_from_buffer_fuzz(
    data: bytes,
    n_val: int,
    bogus_len: int,
    cut: int,
) -> None:
    """Fuzz _loads_from_buffer over raw OOB frames, structured <BQ headers, and truncations."""
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(b"")

    # 1. Arbitrary 0..512-byte body behind _OOB_FRAME_TAG as both bytes and memoryview.
    oob_fuzz = bytes([_OOB_FRAME_TAG]) + data
    _assert_loads_validation_only(oob_fuzz)
    mv_fuzz = memoryview(oob_fuzz)
    try:
        _assert_loads_validation_only(mv_fuzz)
    finally:
        mv_fuzz.release()

    # 2. Structured <BQ header with adversarial `n` up to 2**64 - 1 and arbitrary tail.
    if n_val > 0:
        header_only = struct.pack("<BQ", _OOB_FRAME_TAG, n_val)
        with pytest.raises(pickle.UnpicklingError):
            _loads_from_buffer(header_only)
        if n_val > len(data) // 8:
            with pytest.raises(pickle.UnpicklingError):
                _loads_from_buffer(header_only + data)

    # 3. Bogus lengths/offsets wrapping an otherwise valid protocol-5 pickle stream.
    valid_stream = pickle.dumps({"ok": True, "payload": data[:32]}, protocol=5)

    # Empty pickle stream (lengths[0] == 0) must raise UnpicklingError.
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(struct.pack("<BQQ", _OOB_FRAME_TAG, 0, 0) + valid_stream)

    # Bogus pickle stream length (either truncated or overflowing len(mv)).
    if bogus_len != len(valid_stream):
        with pytest.raises(pickle.UnpicklingError):
            _loads_from_buffer(
                struct.pack("<BQQ", _OOB_FRAME_TAG, 0, bogus_len) + valid_stream
            )

    # Bogus OOB buffer length with n=1.
    oob_sample = data[:16]
    if bogus_len != len(oob_sample):
        with pytest.raises(pickle.UnpicklingError):
            _loads_from_buffer(
                struct.pack("<BQQQ", _OOB_FRAME_TAG, 1, len(valid_stream), bogus_len)
                + valid_stream
                + oob_sample
            )

    # Valid protocol-5 and framed OOB streams truncated at arbitrary byte cutoffs.
    if cut < len(valid_stream):
        _assert_loads_validation_only(valid_stream[:cut])

    mv_oob = memoryview(oob_sample)
    pb_oob = pickle.PickleBuffer(mv_oob)
    oob_bufs: list[memoryview] = []
    try:
        oob_payload, oob_bufs = _dump_parts(pb_oob)
        oob_frame = bytes(_pack_frame(oob_payload, oob_bufs))
    finally:
        for buf in oob_bufs:
            buf.release()
        pb_oob.release()
        mv_oob.release()
    assert bytes(memoryview(_loads_from_buffer(oob_frame))) == oob_sample
    if cut < len(oob_frame):
        with pytest.raises(pickle.UnpicklingError):
            _loads_from_buffer(oob_frame[:cut])


def test_loads_from_buffer_adversarial_oob_headers() -> None:
    """Deterministic checks for every boundary in _loads_from_buffer OOB frame validation."""
    valid_pickle = pickle.dumps([1, "two", b"three"], protocol=5)

    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(b"")
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(b"\x01")
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(b"\x01\x00\x00\x00")
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(struct.pack("<BQ", _OOB_FRAME_TAG, 0))

    for n in _ADVERSARIAL_U64:
        frame = struct.pack("<BQ", _OOB_FRAME_TAG, n) + b"\x00" * 8
        with pytest.raises(pickle.UnpicklingError):
            _loads_from_buffer(frame)

    # n=0 with valid length 0 (empty pickle stream)
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(struct.pack("<BQQ", _OOB_FRAME_TAG, 0, 0) + valid_pickle)

    # Trailing extra byte not accounted for in lengths table
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(
            struct.pack("<BQQ", _OOB_FRAME_TAG, 0, len(valid_pickle)) + valid_pickle + b"\x00"
        )

    # Missing last byte
    with pytest.raises(pickle.UnpicklingError):
        _loads_from_buffer(
            struct.pack("<BQQ", _OOB_FRAME_TAG, 0, len(valid_pickle)) + valid_pickle[:-1]
        )

    # n=1 where pickle_len + blen overflows or exceeds buffer
    for bogus_blen in (1, 17, (1 << 63) - 1, (1 << 64) - 1):
        with pytest.raises(pickle.UnpicklingError):
            _loads_from_buffer(
                struct.pack("<BQQQ", _OOB_FRAME_TAG, 1, len(valid_pickle), bogus_blen)
                + valid_pickle
            )
