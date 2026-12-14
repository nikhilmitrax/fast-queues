from collections.abc import Callable, Iterable
import sys
from types import TracebackType
from typing import Self, final

if sys.version_info >= (3, 12):
    from collections.abc import Buffer as _Buffer
else:
    from typing import TypeAlias

    _Buffer: TypeAlias = object

__all__ = [
    "__version__",
    "Queue",
    "SpscQueue",
    "FixedQueue",
    "FixedSpscQueue",
    "SlotReadView",
    "SlotWriteView",
    "build_profile",
]

__version__: str

@final
class SlotReadView:
    @property
    def nbytes(self) -> int: ...
    def release(self) -> None: ...
    def __len__(self) -> int: ...
    def __enter__(self) -> memoryview: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        _exc_value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> bool: ...
    if sys.version_info >= (3, 12):
        def __buffer__(self, flags: int, /) -> memoryview: ...
        def __release_buffer__(self, buffer: memoryview, /) -> None: ...

@final
class SlotWriteView:
    @property
    def slot_size(self) -> int: ...
    @property
    def nbytes(self) -> int | None: ...
    def commit(self, length: int) -> None: ...
    def abort(self) -> None: ...
    def __len__(self) -> int: ...
    def __enter__(self) -> memoryview: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        _exc_value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> bool: ...
    if sys.version_info >= (3, 12):
        def __buffer__(self, flags: int, /) -> memoryview: ...
        def __release_buffer__(self, buffer: memoryview, /) -> None: ...

@final
class Queue:
    def __new__(
        cls,
        capacity: int = 4096,
        slot_size: int = 4096,
        producer_claim_limit: int | None = None,
    ) -> Self: ...
    @classmethod
    def _from_descriptor(
        cls,
        name: str,
        capacity: int,
        slot_size: int,
        producer_claim_limit: int | None = None,
    ) -> Self: ...
    def __reduce__(
        self,
    ) -> tuple[Callable[..., Self], tuple[str, int, int, int | None]]: ...
    @property
    def capacity(self) -> int: ...
    @property
    def slot_size(self) -> int: ...
    @property
    def producer_claim_limit(self) -> int | None: ...
    @property
    def closed(self) -> bool: ...
    def put(
        self,
        data: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> None: ...
    def put_nowait(self, data: _Buffer) -> None: ...
    def get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> bytes: ...
    def get_nowait(self) -> bytes: ...
    def get_into(
        self,
        buffer: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def put_many(
        self,
        messages: Iterable[_Buffer],
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many(
        self,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[bytes]: ...
    def put_batch(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_batch_into(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        lengths: _Buffer | None = None,
        check: bool = True,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def claim_get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> SlotReadView: ...
    def qsize(self) -> int: ...
    def empty(self) -> bool: ...
    def full(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        _exc_type: type[BaseException] | None = None,
        _exc_value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> bool: ...

@final
class SpscQueue:
    def __new__(
        cls,
        capacity: int = 4096,
        slot_size: int = 4096,
    ) -> Self: ...
    @classmethod
    def _from_descriptor(
        cls,
        name: str,
        capacity: int,
        slot_size: int,
    ) -> Self: ...
    def __reduce__(
        self,
    ) -> tuple[Callable[..., Self], tuple[str, int, int]]: ...
    @property
    def capacity(self) -> int: ...
    @property
    def slot_size(self) -> int: ...
    @property
    def closed(self) -> bool: ...
    def put(
        self,
        data: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> None: ...
    def put_nowait(self, data: _Buffer) -> None: ...
    def get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> bytes: ...
    def get_nowait(self) -> bytes: ...
    def get_into(
        self,
        buffer: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def put_many(
        self,
        messages: Iterable[_Buffer],
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many(
        self,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[bytes]: ...
    def put_batch(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_batch_into(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        lengths: _Buffer | None = None,
        check: bool = True,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def claim_get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> SlotReadView: ...
    def claim_put(
        self,
        length: int | None = None,
        block: bool = True,
        timeout: float | None = None,
    ) -> SlotWriteView: ...
    def qsize(self) -> int: ...
    def empty(self) -> bool: ...
    def full(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        _exc_type: type[BaseException] | None = None,
        _exc_value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> bool: ...

@final
class FixedQueue:
    def __new__(
        cls,
        capacity: int = 4096,
        record_size: int | None = None,
        producer_claim_limit: int | None = None,
        *,
        slot_size: int | None = None,
    ) -> Self: ...
    @classmethod
    def _from_descriptor(
        cls,
        name: str,
        capacity: int,
        record_size: int,
        producer_claim_limit: int | None = None,
    ) -> Self: ...
    def __reduce__(
        self,
    ) -> tuple[Callable[..., Self], tuple[str, int, int, int | None]]: ...
    @property
    def capacity(self) -> int: ...
    @property
    def record_size(self) -> int: ...
    @property
    def slot_size(self) -> int: ...
    @property
    def producer_claim_limit(self) -> int | None: ...
    @property
    def closed(self) -> bool: ...
    def put(
        self,
        data: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> None: ...
    def put_nowait(self, data: _Buffer) -> None: ...
    def get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> bytes: ...
    def get_nowait(self) -> bytes: ...
    def get_into(
        self,
        buffer: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def put_many(
        self,
        messages: Iterable[_Buffer],
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many(
        self,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[bytes]: ...
    def put_batch(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_batch_into(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        lengths: _Buffer | None = None,
        check: bool = True,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def claim_get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> SlotReadView: ...
    def qsize(self) -> int: ...
    def empty(self) -> bool: ...
    def full(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        _exc_type: type[BaseException] | None = None,
        _exc_value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> bool: ...

@final
class FixedSpscQueue:
    def __new__(
        cls,
        capacity: int = 4096,
        record_size: int | None = None,
        *,
        slot_size: int | None = None,
    ) -> Self: ...
    @classmethod
    def _from_descriptor(
        cls,
        name: str,
        capacity: int,
        record_size: int,
    ) -> Self: ...
    def __reduce__(
        self,
    ) -> tuple[Callable[..., Self], tuple[str, int, int]]: ...
    @property
    def capacity(self) -> int: ...
    @property
    def record_size(self) -> int: ...
    @property
    def slot_size(self) -> int: ...
    @property
    def closed(self) -> bool: ...
    def put(
        self,
        data: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> None: ...
    def put_nowait(self, data: _Buffer) -> None: ...
    def get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> bytes: ...
    def get_nowait(self) -> bytes: ...
    def get_into(
        self,
        buffer: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def put_many(
        self,
        messages: Iterable[_Buffer],
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many(
        self,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[bytes]: ...
    def put_batch(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_batch_into(
        self,
        buffer: _Buffer,
        max_messages: int | None = None,
        *,
        stride: int | None = None,
        lengths: _Buffer | None = None,
        check: bool = True,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def claim_get(
        self,
        block: bool = True,
        timeout: float | None = None,
    ) -> SlotReadView: ...
    def claim_put(
        self,
        length: int | None = None,
        block: bool = True,
        timeout: float | None = None,
    ) -> SlotWriteView: ...
    def qsize(self) -> int: ...
    def empty(self) -> bool: ...
    def full(self) -> bool: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self,
        _exc_type: type[BaseException] | None = None,
        _exc_value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> bool: ...

def build_profile() -> str: ...
