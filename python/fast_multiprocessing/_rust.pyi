from collections.abc import Sequence
from typing import Any

_Buffer = Any


class _QueueBase:
    @property
    def capacity(self) -> int: ...
    @property
    def slot_size(self) -> int: ...
    def put(self, data: bytes, block: bool = True, timeout: float | None = None) -> None: ...
    def put_many(
        self,
        messages: Sequence[bytes],
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def put_many_repeated(
        self,
        data: bytes,
        count: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def put_from(
        self,
        data: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> None: ...
    def put_many_from(
        self,
        buffer: _Buffer,
        payload_size: int,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get(self, block: bool = True, timeout: float | None = None) -> bytes: ...
    def get_many(
        self,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[bytes]: ...
    def get_many_into(
        self,
        buffer: _Buffer,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> list[int]: ...
    def get_many_into_lengths(
        self,
        buffer: _Buffer,
        lengths: _Buffer,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many_into_count(
        self,
        buffer: _Buffer,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many_into_packed_count(
        self,
        buffer: _Buffer,
        payload_size: int,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many_fixed_into_count_unchecked(
        self,
        buffer: _Buffer,
        payload_size: int,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_many_fixed_into_lengths_unchecked(
        self,
        buffer: _Buffer,
        lengths: _Buffer,
        payload_size: int,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def get_into(
        self,
        buffer: _Buffer,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...
    def qsize(self) -> int: ...
    def empty(self) -> bool: ...
    def full(self) -> bool: ...
    def close(self) -> None: ...


class Queue(_QueueBase):
    def __init__(
        self,
        capacity: int = 4096,
        slot_size: int = 4096,
        producer_claim_limit: int | None = None,
    ) -> None: ...
    @property
    def producer_claim_limit(self) -> int | None: ...
    def put_many_from_bytes(
        self,
        data: bytes,
        payload_size: int,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...


class SpscQueue(_QueueBase):
    def __init__(self, capacity: int = 4096, slot_size: int = 4096) -> None: ...
    def put_many_from_bytes(
        self,
        data: bytes,
        payload_size: int,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...


class _FixedQueueBase(_QueueBase):
    @property
    def record_size(self) -> int: ...
    def put_many_from_bytes(
        self,
        data: bytes,
        max_messages: int,
        block: bool = True,
        timeout: float | None = None,
    ) -> int: ...


class FixedQueue(_FixedQueueBase):
    def __init__(
        self,
        capacity: int = 4096,
        record_size: int = 64,
        producer_claim_limit: int | None = None,
    ) -> None: ...
    @property
    def producer_claim_limit(self) -> int | None: ...


class FixedSpscQueue(_FixedQueueBase):
    def __init__(self, capacity: int = 4096, record_size: int = 64) -> None: ...


def build_profile() -> str: ...
