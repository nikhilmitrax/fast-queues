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

__all__ = [
    "FixedQueue",
    "FixedSpscQueue",
    "ObjectQueue",
    "Queue",
    "SlotReadView",
    "SlotWriteView",
    "SpscQueue",
    "__version__",
    "build_profile",
]
