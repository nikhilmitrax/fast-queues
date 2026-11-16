"""Rust-backed multiprocessing primitives for low-latency local IPC."""

from ._object_queue import ObjectQueue
from ._rust import (
    FixedQueue,
    FixedSpscQueue,
    Queue,
    SlotReadView,
    SlotWriteView,
    SpscQueue,
    __version__,
    build_profile,
)
from ._torch_queue import TorchMultiprocessingContext, TorchQueue, get_torch_context

__all__ = [
    "FixedQueue",
    "FixedSpscQueue",
    "ObjectQueue",
    "Queue",
    "SlotReadView",
    "SlotWriteView",
    "SpscQueue",
    "TorchMultiprocessingContext",
    "TorchQueue",
    "__version__",
    "build_profile",
    "get_torch_context",
]
