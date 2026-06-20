"""Rust-backed multiprocessing primitives."""

from ._rust import Queue, build_profile

__all__ = ["Queue", "build_profile"]
