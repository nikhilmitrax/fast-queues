"""Rust-backed multiprocessing primitives."""

from ._rust import FixedSpscQueue, Queue, SpscQueue, build_profile

__all__ = ["FixedSpscQueue", "Queue", "SpscQueue", "build_profile"]
