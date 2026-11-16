"""PyTorch-compatible multiprocessing queue and context backed by ObjectQueue."""

from __future__ import annotations

from collections.abc import Callable, Iterable
import ctypes
import importlib
import multiprocessing.context as mp_context
import pickle
import sys
from types import TracebackType
from typing import Any, Literal, SupportsIndex, TypeAlias, overload

from ._object_queue import ObjectQueue, _dump_parts_with_reductions
from ._rust import Queue, SpscQueue

TensorMode: TypeAlias = Literal["shared", "inline", "auto"]
_VALID_TENSOR_MODES = frozenset({"shared", "inline", "auto"})

_TORCH_MOD: Any = None
_TORCH_REDUCTIONS_MOD: Any = None


def _ensure_torch() -> tuple[Any, Any]:
    """Lazily import ``torch`` and ``torch.multiprocessing.reductions``."""
    global _TORCH_MOD, _TORCH_REDUCTIONS_MOD
    if (
        _TORCH_MOD is not None
        and sys.modules.get("torch") is _TORCH_MOD
        and _TORCH_REDUCTIONS_MOD is not None
    ):
        return _TORCH_MOD, _TORCH_REDUCTIONS_MOD

    try:
        torch_mod = importlib.import_module("torch")
        reductions_mod = importlib.import_module("torch.multiprocessing.reductions")
    except ImportError as exc:
        raise ModuleNotFoundError(
            "TorchQueue requires PyTorch ('torch') to be installed"
        ) from exc

    _TORCH_MOD = torch_mod
    _TORCH_REDUCTIONS_MOD = reductions_mod
    return torch_mod, reductions_mod


def _validate_int_arg(value: int, name: str, *, min_value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int")
    if value < min_value:
        if min_value == 0:
            raise ValueError(f"{name} must be non-negative")
        if min_value == 1:
            raise ValueError(f"{name} must be greater than 0")
        raise ValueError(f"{name} must be at least {min_value}")
    return value


def _validate_tensor_options(
    tensor_mode: str,
    inline_max_bytes: int | None,
) -> TensorMode:
    if tensor_mode not in _VALID_TENSOR_MODES:
        raise ValueError(
            f"tensor_mode must be one of 'shared', 'inline', or 'auto', got {tensor_mode!r}"
        )
    if inline_max_bytes is not None:
        _validate_int_arg(inline_max_bytes, "inline_max_bytes", min_value=1)
        if tensor_mode == "shared":
            raise ValueError(
                "inline_max_bytes is only supported when tensor_mode is 'inline' or 'auto'"
            )
    return tensor_mode  # type: ignore[return-value]


def _resolve_capacity(
    maxsize: int,
    capacity: int | None,
    *,
    spsc: bool,
    default_capacity: int = 512,
) -> tuple[int, int]:
    _validate_int_arg(maxsize, "maxsize", min_value=0)
    if capacity is not None:
        _validate_int_arg(capacity, "capacity", min_value=1)
        if maxsize > 0:
            raise ValueError("specify either maxsize or capacity, not both")
        return capacity, capacity
    if maxsize > 0:
        min_cap = 1 if spsc else 2
        resolved = max(min_cap, 1 << (maxsize - 1).bit_length())
        return resolved, maxsize
    return default_capacity, 0


def _rebuild_inline_cpu_storage(raw_buf: Any) -> Any:
    """Reconstruct a writable ``torch.UntypedStorage`` from a received payload buffer."""
    torch_mod, _ = _ensure_torch()
    if isinstance(raw_buf, bytearray):
        if len(raw_buf) == 0:
            return torch_mod.UntypedStorage(0)
        return torch_mod.frombuffer(raw_buf, dtype=torch_mod.uint8).untyped_storage()

    mv = memoryview(raw_buf)
    try:
        if mv.nbytes == 0:
            return torch_mod.UntypedStorage(0)
        writable = bytearray(mv)
    finally:
        mv.release()
    return torch_mod.frombuffer(writable, dtype=torch_mod.uint8).untyped_storage()


def _rebuild_inline_cpu_tensor_from_storage(
    storage: Any,
    dtype: Any,
    shape: tuple[int, ...],
    strides: tuple[int, ...],
    storage_offset: int,
    requires_grad: bool,
) -> Any:
    """Reconstruct a CPU ``torch.Tensor`` view over an unshared ``UntypedStorage``."""
    torch_mod, _ = _ensure_torch()
    out = torch_mod.empty((0,), dtype=dtype, device="cpu")
    out.set_(storage, storage_offset, shape, strides)
    if requires_grad:
        out.requires_grad_(True)
    return out


class _InlineCpuStorageBox:
    """Picklable carrier wrapping a CPU storage byte buffer via PEP 574 PickleBuffer."""

    __slots__ = ("_pb",)

    def __init__(self, buf: Any) -> None:
        self._pb = pickle.PickleBuffer(buf)

    def __reduce_ex__(
        self,
        protocol: SupportsIndex,
    ) -> tuple[Callable[[Any], Any], tuple[Any]]:
        if int(protocol) >= 5:
            return (_rebuild_inline_cpu_storage, (self._pb,))
        with memoryview(self._pb) as mv:
            return (_rebuild_inline_cpu_storage, (bytes(mv),))


def _reconstruct_torch_queue(
    raw_queue: Queue | SpscQueue,
    spsc: bool,
    maxsize: int,
    tensor_mode: TensorMode,
    inline_max_bytes: int | None,
) -> TorchQueue:
    _ensure_torch()
    obj = TorchQueue.__new__(TorchQueue)
    obj._queue = raw_queue
    obj._spsc = spsc
    obj._pending_raw = None
    obj._reductions = True
    obj._maxsize = maxsize
    obj._tensor_mode = tensor_mode
    obj._inline_max_bytes = inline_max_bytes
    obj._local_closed = False
    return obj


class TorchQueue(ObjectQueue):
    """Drop-in ``torch.multiprocessing.Queue`` replacement backed by shared-memory rings.

    Uses ``multiprocessing.reduction.ForkingPickler`` so PyTorch's registered
    tensor/storage reducers execute on send and receive:

    - ``tensor_mode="shared"`` (default): exact ``torch.multiprocessing.Queue``
      semantics—CPU tensors are moved to PyTorch shared memory (``is_shared()``
      is ``True``) and CUDA tensors pass CUDA IPC handles regardless of
      ``slot_size``.
    - ``tensor_mode="inline"``: serializes unshared CPU tensor bytes directly
      inside the preallocated ring slot via PEP 574 ``PickleBuffer`` framing,
      eliminating per-tensor shared-memory segment allocation and fd passing
      while sending value copies (``is_shared()`` is ``False`` on the consumer).
      CUDA, sparse, quantized, nested, non-leaf autograd, and subclass tensors
      still delegate to PyTorch's reducers.
    - ``tensor_mode="auto"``: sends pre-shared (``is_shared()``) and oversized
      CPU tensors via PyTorch's shared-memory reducers while inlining smaller
      unshared CPU tensors into the ring slot up to ``inline_max_bytes`` (or
      ``slot_size - 1024`` by default).

    ``maxsize`` is rounded up to a power-of-two ring ``capacity`` (``>= 2`` for
    MPMC, ``>= 1`` for SPSC); ``maxsize=0`` defaults to ``capacity=512``.
    Only use with trusted local processes, as unpickling can execute arbitrary
    Python code.
    """

    __slots__ = ("_maxsize", "_tensor_mode", "_inline_max_bytes", "_local_closed")

    def __init__(
        self,
        maxsize: int = 0,
        *,
        capacity: int | None = None,
        slot_size: int = 65_536,
        spsc: bool = False,
        producer_claim_limit: int | None = None,
        tensor_mode: TensorMode = "shared",
        inline_max_bytes: int | None = None,
    ) -> None:
        _ensure_torch()
        mode = _validate_tensor_options(tensor_mode, inline_max_bytes)
        resolved_capacity, resolved_maxsize = _resolve_capacity(
            maxsize,
            capacity,
            spsc=bool(spsc),
            default_capacity=512,
        )
        super().__init__(
            capacity=resolved_capacity,
            slot_size=slot_size,
            spsc=spsc,
            producer_claim_limit=producer_claim_limit,
            reductions=True,
        )
        self._maxsize = resolved_maxsize
        self._tensor_mode: TensorMode = mode
        self._inline_max_bytes = inline_max_bytes
        self._local_closed = False

    def __reduce__(
        self,
    ) -> tuple[Callable[..., TorchQueue], tuple[Any, ...]]:
        return (
            _reconstruct_torch_queue,
            (
                self._queue,
                self._spsc,
                self._maxsize,
                self._tensor_mode,
                self._inline_max_bytes,
            ),
        )

    @property
    def maxsize(self) -> int:
        return self._maxsize

    @property
    def tensor_mode(self) -> TensorMode:
        return self._tensor_mode

    @property
    def inline_max_bytes(self) -> int | None:
        return self._inline_max_bytes

    @property
    def closed(self) -> bool:
        return self._local_closed or self._queue.closed

    def _check_local_open(self) -> None:
        if self._local_closed:
            raise ValueError(f"Queue {self!r} is closed")

    def _serialize_item(self, obj: Any) -> tuple[bytes, list[memoryview], list[Any]]:
        if self._tensor_mode == "shared":
            data, buffers = _dump_parts_with_reductions(obj)
            return data, buffers, []

        torch_mod, reductions_mod = _ensure_torch()
        tensor_cls = torch_mod.Tensor
        strided_layout = torch_mod.strided
        mode = self._tensor_mode
        inline_limit = self._inline_max_bytes
        if inline_limit is not None:
            budget = inline_limit
        elif mode == "auto":
            budget = max(0, self.slot_size - 1024)
        else:
            budget = self.slot_size

        keepalive: list[Any] = []
        storage_memo: dict[tuple[int, int], _InlineCpuStorageBox] = {}
        accumulated_bytes = 0

        def _reduce_tensor_inline(tensor: Any) -> Any:
            nonlocal accumulated_bytes

            if (
                type(tensor) is not tensor_cls
                or tensor.device.type != "cpu"
                or tensor.layout is not strided_layout
                or tensor.is_quantized
                or tensor.is_nested
                or tensor.is_conj()
                or tensor.is_neg()
                or (tensor.requires_grad and not tensor.is_leaf)
                or getattr(tensor, "_backward_hooks", None)
            ):
                return reductions_mod.reduce_tensor(tensor)

            if mode == "auto" and tensor.is_shared():
                return reductions_mod.reduce_tensor(tensor)

            numel = int(tensor.numel())
            if numel == 0:
                box = _InlineCpuStorageBox(b"")
                return (
                    _rebuild_inline_cpu_tensor_from_storage,
                    (
                        box,
                        tensor.dtype,
                        tuple(tensor.shape),
                        tuple(tensor.stride()),
                        0,
                        bool(tensor.requires_grad),
                    ),
                )

            storage = tensor.untyped_storage()
            storage_nbytes = int(storage.nbytes())
            if storage_nbytes == 0:
                box = _InlineCpuStorageBox(b"")
                return (
                    _rebuild_inline_cpu_tensor_from_storage,
                    (
                        box,
                        tensor.dtype,
                        tuple(tensor.shape),
                        tuple(tensor.stride()),
                        0,
                        bool(tensor.requires_grad),
                    ),
                )

            tensor_nbytes = numel * int(tensor.element_size())
            use_existing_storage = (
                storage_nbytes <= max(tensor_nbytes * 2, 4096)
                and storage_nbytes <= budget
            )
            effective_bytes = storage_nbytes if use_existing_storage else tensor_nbytes

            if mode == "auto":
                if use_existing_storage:
                    key = (int(storage.data_ptr()), storage_nbytes)
                    cached_box = storage_memo.get(key)
                    if cached_box is not None:
                        return (
                            _rebuild_inline_cpu_tensor_from_storage,
                            (
                                cached_box,
                                tensor.dtype,
                                tuple(tensor.shape),
                                tuple(tensor.stride()),
                                int(tensor.storage_offset()),
                                bool(tensor.requires_grad),
                            ),
                        )
                if accumulated_bytes + effective_bytes > budget:
                    return reductions_mod.reduce_tensor(tensor)
            else:
                if inline_limit is not None and effective_bytes > inline_limit:
                    raise ValueError(
                        f"tensor byte size ({effective_bytes}) exceeds inline_max_bytes "
                        f"({inline_limit})"
                    )
                if inline_limit is None and effective_bytes > self.slot_size:
                    raise ValueError(
                        f"serialized tensor ({effective_bytes} bytes) exceeds slot_size "
                        f"({self.slot_size})"
                    )

            if use_existing_storage:
                ptr = int(storage.data_ptr())
                key = (ptr, storage_nbytes)
                cached_box = storage_memo.get(key)
                if cached_box is None:
                    raw_arr = (ctypes.c_ubyte * storage_nbytes).from_address(ptr)
                    keepalive.append((tensor, storage, raw_arr))
                    cached_box = _InlineCpuStorageBox(raw_arr)
                    storage_memo[key] = cached_box
                    accumulated_bytes += storage_nbytes
                return (
                    _rebuild_inline_cpu_tensor_from_storage,
                    (
                        cached_box,
                        tensor.dtype,
                        tuple(tensor.shape),
                        tuple(tensor.stride()),
                        int(tensor.storage_offset()),
                        bool(tensor.requires_grad),
                    ),
                )

            contig = tensor.detach().clone(memory_format=torch_mod.contiguous_format)
            c_storage = contig.untyped_storage()
            c_nbytes = int(c_storage.nbytes())
            c_ptr = int(c_storage.data_ptr())
            raw_arr = (ctypes.c_ubyte * c_nbytes).from_address(c_ptr)
            keepalive.append((contig, c_storage, raw_arr))
            box = _InlineCpuStorageBox(raw_arr)
            accumulated_bytes += c_nbytes
            return (
                _rebuild_inline_cpu_tensor_from_storage,
                (
                    box,
                    tensor.dtype,
                    tuple(contig.shape),
                    tuple(contig.stride()),
                    0,
                    bool(tensor.requires_grad),
                ),
            )

        data, buffers = _dump_parts_with_reductions(
            obj,
            custom_reducers={tensor_cls: _reduce_tensor_inline},
        )
        return data, buffers, keepalive

    def put(
        self,
        obj: Any,
        block: bool = True,
        timeout: float | None = None,
    ) -> None:
        self._check_local_open()
        super().put(obj, block=block, timeout=timeout)

    def get(self, block: bool = True, timeout: float | None = None) -> Any:
        self._check_local_open()
        return super().get(block=block, timeout=timeout)

    def put_many(
        self,
        items: Iterable[Any],
        block: bool = True,
        timeout: float | None = None,
    ) -> int:
        self._check_local_open()
        return super().put_many(items, block=block, timeout=timeout)

    def get_many(
        self,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[Any]:
        self._check_local_open()
        return super().get_many(max_messages, block=block, timeout=timeout)

    def close(self, *, global_close: bool = False) -> None:
        """Mark this handle closed; pass ``global_close=True`` to close the shared ring."""
        self._local_closed = True
        if global_close:
            super().close()

    def close_global(self) -> None:
        """Close both this handle and the underlying shared-memory ring."""
        self.close(global_close=True)

    def cancel_join_thread(self) -> None:
        """No-op compatibility method for ``multiprocessing.Queue`` callers."""

    def join_thread(self) -> None:
        """No-op compatibility method (requires the queue handle to be closed first)."""
        if not self.closed:
            raise ValueError("Queue is not closed")

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc: BaseException | None = None,
        tb: TracebackType | None = None,
    ) -> Literal[False]:
        self.close(global_close=True)
        return False


class TorchMultiprocessingContext(mp_context.BaseContext):
    """``multiprocessing`` context returning :class:`TorchQueue` from ``Queue()``."""

    def __init__(
        self,
        base_ctx: mp_context.BaseContext,
        *,
        maxsize: int = 0,
        capacity: int | None = None,
        slot_size: int = 65_536,
        producer_claim_limit: int | None = None,
        tensor_mode: TensorMode = "shared",
        inline_max_bytes: int | None = None,
    ) -> None:
        _ensure_torch()
        mode = _validate_tensor_options(tensor_mode, inline_max_bytes)
        _validate_int_arg(slot_size, "slot_size", min_value=1)
        if producer_claim_limit is not None:
            _validate_int_arg(producer_claim_limit, "producer_claim_limit", min_value=1)
        if capacity is not None:
            _validate_int_arg(capacity, "capacity", min_value=2)
            if capacity & (capacity - 1) != 0:
                raise ValueError("capacity must be a power of two")
        _validate_int_arg(maxsize, "maxsize", min_value=0)
        if capacity is not None and maxsize > 0:
            raise ValueError("specify either maxsize or capacity, not both")

        self._base = base_ctx
        self._raw_maxsize = maxsize
        self._raw_capacity = capacity
        if maxsize == 0 and capacity is None:
            self._effective_capacity: int | None = 128
        else:
            self._effective_capacity = capacity
        self._slot_size = slot_size
        self._producer_claim_limit = producer_claim_limit
        self._tensor_mode: TensorMode = mode
        self._inline_max_bytes = inline_max_bytes

    @property
    def Process(self) -> Any:
        return getattr(self._base, "Process")

    def Queue(self, maxsize: int = 0) -> TorchQueue:  # type: ignore[override]
        _validate_int_arg(maxsize, "maxsize", min_value=0)
        if maxsize > 0:
            return TorchQueue(
                maxsize=maxsize,
                slot_size=self._slot_size,
                producer_claim_limit=self._producer_claim_limit,
                tensor_mode=self._tensor_mode,
                inline_max_bytes=self._inline_max_bytes,
            )
        return TorchQueue(
            maxsize=self._raw_maxsize,
            capacity=self._effective_capacity if self._raw_maxsize == 0 else None,
            slot_size=self._slot_size,
            producer_claim_limit=self._producer_claim_limit,
            tensor_mode=self._tensor_mode,
            inline_max_bytes=self._inline_max_bytes,
        )

    def SimpleQueue(self) -> Any:
        return self._base.SimpleQueue()

    @overload
    def get_start_method(self, allow_none: Literal[False] = False) -> str: ...

    @overload
    def get_start_method(self, allow_none: bool = ...) -> str | None: ...

    def get_start_method(self, allow_none: bool = False) -> str | None:
        return self._base.get_start_method(allow_none=allow_none)

    def get_context(  # type: ignore[override]
        self,
        method: str | None = None,
    ) -> TorchMultiprocessingContext:
        if method is None:
            return self
        return TorchMultiprocessingContext(
            self._base.get_context(method),
            maxsize=self._raw_maxsize,
            capacity=self._raw_capacity,
            slot_size=self._slot_size,
            producer_claim_limit=self._producer_claim_limit,
            tensor_mode=self._tensor_mode,
            inline_max_bytes=self._inline_max_bytes,
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._base, name)


def get_torch_context(
    method: str | None = None,
    *,
    maxsize: int = 0,
    capacity: int | None = None,
    slot_size: int = 65_536,
    producer_claim_limit: int | None = None,
    tensor_mode: TensorMode = "shared",
    inline_max_bytes: int | None = None,
) -> TorchMultiprocessingContext:
    """Return a ``BaseContext`` suitable for ``torch.utils.data.DataLoader``."""
    _ensure_torch()
    torch_mp = importlib.import_module("torch.multiprocessing")
    base_ctx = torch_mp.get_context(method)
    return TorchMultiprocessingContext(
        base_ctx,
        maxsize=maxsize,
        capacity=capacity,
        slot_size=slot_size,
        producer_claim_limit=producer_claim_limit,
        tensor_mode=tensor_mode,
        inline_max_bytes=inline_max_bytes,
    )
