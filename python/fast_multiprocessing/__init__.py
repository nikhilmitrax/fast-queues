"""Rust-backed multiprocessing primitives."""

from ._rust import Queue

__all__ = ["Queue"]
