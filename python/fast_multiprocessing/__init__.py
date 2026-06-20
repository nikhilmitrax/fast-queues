"""Rust-backed multiprocessing primitives."""

from ._rust import FixedQueue, FixedSpscQueue, Queue, SpscQueue, build_profile

__all__ = ["FixedQueue", "FixedSpscQueue", "Queue", "SpscQueue", "build_profile"]
