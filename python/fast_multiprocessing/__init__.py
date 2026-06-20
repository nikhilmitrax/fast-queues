"""Rust-backed multiprocessing primitives."""

from ._rust import Queue, SpscQueue, build_profile

__all__ = ["Queue", "SpscQueue", "build_profile"]
