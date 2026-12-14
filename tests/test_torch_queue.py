"""Tests for ObjectQueue(reductions=True), TorchQueue, and DataLoader integration."""

from __future__ import annotations

import gc
import importlib.util
import multiprocessing as mp
from multiprocessing.reduction import DupFd, ForkingPickler
import os
import pickle
import tempfile
from typing import Any
from unittest.mock import patch
import sys

import pytest

import fast_queues as fq
from fast_queues import ObjectQueue, TorchMultiprocessingContext, TorchQueue, get_torch_context

_HAS_TORCH = importlib.util.find_spec("torch") is not None


class _CustomRegisteredPair:
    """Custom type registered with ForkingPickler.register (not copyreg)."""

    def __init__(self, left: int, right: str) -> None:
        self.left = left
        self.right = right

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, _CustomRegisteredPair)
            and self.left == other.left
            and self.right == other.right
        )


def _rebuild_registered_pair(left: int, right: str) -> _CustomRegisteredPair:
    return _CustomRegisteredPair(left, right)


ForkingPickler.register(
    _CustomRegisteredPair,
    lambda obj: (_rebuild_registered_pair, (obj.left, obj.right)),
)


def _reductions_fd_worker(in_q: ObjectQueue, out_q: ObjectQueue) -> None:
    msg = in_q.get(timeout=5.0)
    pair = msg["pair"]
    raw_oob = bytes(memoryview(msg["oob"]))
    fd = msg["fd"].detach()
    try:
        file_bytes = os.pread(fd, 32, 0)
    finally:
        os.close(fd)
    out_q.put({"pair": pair, "oob": raw_oob, "file_bytes": file_bytes})


def _torch_shared_worker(q_in: TorchQueue, q_out: TorchQueue) -> None:
    import torch

    item = q_in.get(timeout=10.0)
    assert isinstance(item, torch.Tensor)
    assert item.is_shared() is True
    item[0] = 999.0
    q_out.put(item.sum().item())


def _torch_echo_worker(q_in: TorchQueue, q_out: TorchQueue, received: Any) -> None:
    msg = q_in.get(timeout=10.0)
    q_out.put(msg)
    assert received.wait(15.0), "parent did not receive tensor"


def _torch_local_close_worker(q_in: TorchQueue, q_out: TorchQueue, received: Any) -> None:
    val = q_in.get(timeout=10.0)
    q_out.put(val + 1)
    assert received.wait(15.0), "parent did not receive tensor"


def _start_method_params() -> list[Any]:
    available = set(mp.get_all_start_methods())
    params: list[Any] = []
    for method in ("spawn", "fork", "forkserver"):
        marks: list[Any] = [pytest.mark.process]
        if method == "fork":
            marks.append(pytest.mark.fork)
        if method not in available:
            marks.append(pytest.mark.skip(reason=f"start method {method!r} unavailable"))
        params.append(pytest.param(method, marks=marks, id=method))
    return params


START_METHOD_PARAMS = _start_method_params()


# ---------------------------------------------------------------------------
# Zero-dependency tests (always run even without PyTorch installed)
# ---------------------------------------------------------------------------


def test_import_fast_queues_does_not_load_torch() -> None:
    was_loaded = "torch" in sys.modules
    if not was_loaded:
        importlib.reload(fq)
        assert "torch" not in sys.modules


def test_torch_queue_raises_clear_error_when_torch_missing() -> None:
    with patch.dict(sys.modules, {"torch": None, "torch.multiprocessing": None}):
        with pytest.raises(ModuleNotFoundError, match="PyTorch"):
            TorchQueue()
        with pytest.raises(ModuleNotFoundError, match="PyTorch"):
            get_torch_context("spawn")


def test_object_queue_reductions_default_and_custom_reducers_with_dupfd(
    queue_factory: Any,
) -> None:
    with queue_factory(ObjectQueue, capacity=4, slot_size=1024) as default_oq:
        assert default_oq.reductions is False

    in_q = queue_factory(ObjectQueue, capacity=4, slot_size=4096, reductions=True)
    out_q = queue_factory(ObjectQueue, capacity=4, slot_size=4096, reductions=True)
    assert in_q.reductions is True

    # Single-process round-trip with put_many / get_many and custom reducer + PickleBuffer
    pair = _CustomRegisteredPair(42, "hello")
    oob_data = bytearray(b"oob-payload-bytes")
    assert in_q.put_many([{"pair": pair, "oob": pickle.PickleBuffer(oob_data)}]) == 1
    got_list = in_q.get_many(1)
    assert len(got_list) == 1
    assert got_list[0]["pair"] == pair
    assert bytes(memoryview(got_list[0]["oob"])) == b"oob-payload-bytes"

    # Cross-process DupFd + custom ForkingPickler reducer + PickleBuffer
    ctx = mp.get_context("spawn")
    with tempfile.TemporaryFile() as tf:
        tf.write(b"dupfd-across-object-queue")
        tf.flush()
        proc = ctx.Process(target=_reductions_fd_worker, args=(in_q, out_q))
        proc.start()
        try:
            in_q.put(
                {
                    "pair": _CustomRegisteredPair(7, "spawn"),
                    "oob": pickle.PickleBuffer(bytearray(b"frame-7")),
                    "fd": DupFd(tf.fileno()),
                }
            )
            reply = out_q.get(timeout=10.0)
            proc.join(10.0)
            assert proc.exitcode == 0
            assert reply["pair"] == _CustomRegisteredPair(7, "spawn")
            assert reply["oob"] == b"frame-7"
            assert reply["file_bytes"] == b"dupfd-across-object-queue"
        finally:
            if proc.is_alive():
                proc.terminate()
                proc.join()


# ---------------------------------------------------------------------------
# PyTorch tests (skipped cleanly when torch is not installed)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _HAS_TORCH, reason="PyTorch is not installed")
def test_torch_queue_constructor_validation_and_compat_methods(
    shm_cleanup: Any,
) -> None:
    with shm_cleanup.track(TorchQueue()) as default_q:
        assert default_q.maxsize == 0
        assert default_q.capacity == 512
        assert default_q.slot_size == 65_536
        assert default_q.spsc is False
        assert default_q.tensor_mode == "shared"
        assert default_q.inline_max_bytes is None
        assert default_q.reductions is True

    # Non-power-of-two maxsize rounds up (and maxsize=1 rounds up to 2 for MPMC)
    with shm_cleanup.track(TorchQueue(maxsize=1)) as q1:
        assert q1.maxsize == 1
        assert q1.capacity == 2
    with shm_cleanup.track(TorchQueue(maxsize=5)) as q5:
        assert q5.maxsize == 5
        assert q5.capacity == 8
    with shm_cleanup.track(TorchQueue(maxsize=1, spsc=True)) as qs1:
        assert qs1.maxsize == 1
        assert qs1.capacity == 1
    with shm_cleanup.track(TorchQueue(capacity=4, tensor_mode="auto", inline_max_bytes=1024)) as qa:
        assert qa.maxsize == 4
        assert qa.capacity == 4
        assert qa.tensor_mode == "auto"
        assert qa.inline_max_bytes == 1024

    with pytest.raises(ValueError, match="either maxsize or capacity"):
        TorchQueue(maxsize=4, capacity=4)
    with pytest.raises(ValueError, match="non-negative"):
        TorchQueue(maxsize=-1)
    with pytest.raises(TypeError, match="int"):
        TorchQueue(maxsize=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="tensor_mode"):
        TorchQueue(tensor_mode="invalid")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="inline_max_bytes"):
        TorchQueue(tensor_mode="shared", inline_max_bytes=128)
    with pytest.raises(ValueError, match="greater than 0"):
        TorchQueue(tensor_mode="inline", inline_max_bytes=0)
    with pytest.raises(ValueError, match="spsc=True"):
        TorchQueue(capacity=4, spsc=True, producer_claim_limit=2)
    with pytest.raises(ValueError, match="at least 2"):
        TorchQueue(capacity=1, spsc=False)


@pytest.mark.skipif(not _HAS_TORCH, reason="PyTorch is not installed")
def test_torch_queue_local_vs_global_close_and_join_thread(
    queue_factory: Any,
) -> None:
    import torch

    tq = queue_factory(TorchQueue, capacity=4, slot_size=4096)
    tq.cancel_join_thread()
    with pytest.raises(ValueError, match="not closed"):
        tq.join_thread()

    # Local close marks this handle closed without closing the underlying shared ring
    tq_sender = queue_factory(TorchQueue, capacity=4, slot_size=4096)
    ctx = mp.get_context("spawn")
    reply_q = queue_factory(TorchQueue, capacity=4, slot_size=4096)
    received = ctx.Event()
    proc = ctx.Process(target=_torch_local_close_worker, args=(tq_sender, reply_q, received))
    proc.start()
    try:
        tq_sender.put(torch.tensor(41))
        tq_sender.close()
        assert tq_sender.closed is True
        tq_sender.join_thread()  # succeeds once closed
        with pytest.raises(ValueError, match="closed"):
            tq_sender.put(torch.tensor(1))
        with pytest.raises(ValueError, match="closed"):
            tq_sender.get(block=False)
        with pytest.raises(ValueError, match="closed"):
            tq_sender.put_many([1])
        with pytest.raises(ValueError, match="closed"):
            tq_sender.get_many(1)

        out = reply_q.get(timeout=10.0)
        received.set()
        assert int(out.item()) == 42
        proc.join(10.0)
        assert proc.exitcode == 0
    finally:
        if proc.is_alive():
            proc.terminate()
            proc.join()

    # Global close drains buffered items on another handle, then raises RuntimeError
    tq.put(torch.tensor(7))
    tq2_bytes = pickle.dumps(tq)
    tq2 = pickle.loads(tq2_bytes)
    tq.close_global()
    assert tq.closed is True
    assert tq2.closed is True
    assert int(tq2.get_nowait().item()) == 7
    with pytest.raises(RuntimeError, match="queue is closed"):
        tq2.get_nowait()


@pytest.mark.skipif(not _HAS_TORCH, reason="PyTorch is not installed")
@pytest.mark.parametrize("start_method", START_METHOD_PARAMS)
def test_torch_queue_shared_mode_across_processes(
    request: pytest.FixtureRequest,
    start_method: str,
    queue_factory: Any,
) -> None:
    import torch

    ctx = mp.get_context(start_method)
    q_in = queue_factory(TorchQueue, capacity=4, slot_size=4096, tensor_mode="shared")
    q_out = queue_factory(TorchQueue, capacity=4, slot_size=4096, tensor_mode="shared")

    if start_method == "fork":
        # The child cannot reuse the parent's parallel reduction thread pool.
        threads = torch.get_num_threads()
        torch.set_num_threads(1)
        request.addfinalizer(lambda: torch.set_num_threads(threads))

    # 2 MiB tensor over 4096 B slot_size proves shared-memory handle passing
    big = torch.arange(524_288, dtype=torch.float32)  # 2 MiB
    big.share_memory_()
    proc = ctx.Process(target=_torch_shared_worker, args=(q_in, q_out))
    proc.start()
    try:
        q_in.put(big)
        remote_sum = q_out.get(timeout=10.0)
        proc.join(10.0)
        assert proc.exitcode == 0
        assert float(big[0].item()) == 999.0
        assert remote_sum == pytest.approx(float(big.sum().item()))
    finally:
        if proc.is_alive():
            proc.terminate()
            proc.join()

    # Dict/tuple batches, nn.Parameter, and strided views
    q_echo = queue_factory(TorchQueue, capacity=4, slot_size=4096, tensor_mode="shared")
    base = torch.arange(24, dtype=torch.float32).reshape(4, 6)
    param = torch.nn.Parameter(torch.ones(3))
    received = ctx.Event()
    proc2 = ctx.Process(target=_torch_echo_worker, args=(q_in, q_echo, received))
    proc2.start()
    try:
        q_in.put({"view": base.T, "param": param, "meta": ("ok", 1)})
        got = q_echo.get(timeout=10.0)
        received.set()
        proc2.join(10.0)
        assert proc2.exitcode == 0
        assert torch.equal(got["view"], base.T)
        assert got["view"].is_shared() is True
        assert isinstance(got["param"], torch.nn.Parameter)
        assert torch.equal(got["param"].data, param.data)
        assert got["meta"] == ("ok", 1)
    finally:
        if proc2.is_alive():
            proc2.terminate()
            proc2.join()


@pytest.mark.skipif(not _HAS_TORCH, reason="PyTorch is not installed")
@pytest.mark.parametrize("spsc", [False, True], ids=["mpmc", "spsc"])
def test_torch_queue_inline_mode_dtypes_shapes_views_and_aliasing(
    spsc: bool,
    queue_factory: Any,
) -> None:
    import torch

    tq = queue_factory(TorchQueue, capacity=8, slot_size=4096, spsc=spsc, tensor_mode="inline")

    # Diverse CPU dtypes including bfloat16, float16, bool, complex64
    dtypes = [
        torch.float32,
        torch.float64,
        torch.float16,
        torch.bfloat16,
        torch.int64,
        torch.int32,
        torch.uint8,
        torch.bool,
        torch.complex64,
    ]
    for dt in dtypes:
        if dt is torch.bool:
            src = torch.tensor([True, False, True, False], dtype=dt)
        elif dt.is_complex:
            src = torch.tensor([1 + 2j, -3 + 0.5j], dtype=dt)
        else:
            src = torch.arange(8, dtype=dt)
        tq.put(src)
        got = tq.get()
        assert got.dtype == dt
        assert got.is_shared() is False
        assert torch.equal(got, src)

    # 0-D scalar and 0-element empty tensors
    scalar = torch.tensor(3.25, dtype=torch.float32)
    empty1 = torch.empty(0, dtype=torch.float32)
    empty2 = torch.empty((0, 3), dtype=torch.bfloat16)
    for item in (scalar, empty1, empty2):
        tq.put(item)
        got = tq.get()
        assert got.shape == item.shape
        assert got.dtype == item.dtype
        assert torch.equal(got, item)

    # Strided/transposed view, expanded 0-stride view, non-zero storage_offset, requires_grad
    mat = torch.arange(20, dtype=torch.float32).reshape(4, 5)
    transposed = mat.T
    expanded = torch.tensor([7.0]).expand(6)
    offset_slice = torch.arange(16, dtype=torch.float32)[5:11]
    leaf_grad = torch.tensor([1.0, 2.0, 3.0], requires_grad=True)

    for item in (transposed, expanded, offset_slice, leaf_grad):
        tq.put(item)
        got = tq.get()
        assert got.shape == item.shape
        assert got.stride() == item.stride()
        assert got.requires_grad == item.requires_grad
        assert torch.equal(got, item)

    # Non-leaf tensor with requires_grad raises RuntimeError just like torch.multiprocessing.Queue
    non_leaf = leaf_grad * 2.0
    with pytest.raises(RuntimeError, match="non-leaf"):
        tq.put(non_leaf)

    # Sibling views sharing one compact storage preserve storage aliasing
    base = torch.arange(16, dtype=torch.int32)
    tq.put((base[:8], base[4:12]))
    v1, v2 = tq.get()
    assert torch.equal(v1, base[:8])
    assert torch.equal(v2, base[4:12])
    v1[5] = 12345
    assert int(v2[1].item()) == 12345

    # Small slice of a huge 1 MiB storage compacts and fits inside 4096 B slot
    big = torch.arange(262_144, dtype=torch.float32)  # 1 MiB
    small_slice = big[100:108]
    tq.put(small_slice)
    got_slice = tq.get()
    assert torch.equal(got_slice, small_slice)

    # Slot-overwrite isolation & temporary expression lifetime safety
    tq.put(torch.arange(64, dtype=torch.int32) + 1)
    first = tq.get()
    for i in range(8):
        tq.put(torch.full((64,), 900 + i, dtype=torch.int32))
        _ = tq.get()
    assert torch.equal(first, torch.arange(64, dtype=torch.int32) + 1)

    assert tq.put_many([torch.arange(8) + i for i in range(4)]) == 4
    many = tq.get_many(4)
    assert len(many) == 4
    for i, item in enumerate(many):
        assert torch.equal(item, torch.arange(8) + i)


@pytest.mark.skipif(not _HAS_TORCH, reason="PyTorch is not installed")
@pytest.mark.parametrize("start_method", START_METHOD_PARAMS)
def test_torch_queue_inline_and_auto_mode_cross_process(
    start_method: str,
    queue_factory: Any,
) -> None:
    import torch

    ctx = mp.get_context(start_method)
    q_inline_in = queue_factory(
        TorchQueue, capacity=4, slot_size=4096, tensor_mode="inline"
    )
    q_inline_out = queue_factory(
        TorchQueue, capacity=4, slot_size=4096, tensor_mode="inline"
    )
    received = ctx.Event()
    proc = ctx.Process(target=_torch_echo_worker, args=(q_inline_in, q_inline_out, received))
    proc.start()
    try:
        src = torch.arange(16, dtype=torch.bfloat16)
        q_inline_in.put(src)
        got = q_inline_out.get(timeout=10.0)
        received.set()
        proc.join(10.0)
        assert proc.exitcode == 0
        assert got.is_shared() is False
        assert got.dtype == torch.bfloat16
        assert torch.equal(got, src)
    finally:
        if proc.is_alive():
            proc.terminate()
            proc.join()

    # Auto mode:
    # 1. pre-shared small tensor -> stays shared
    # 2. small unshared tensor -> goes inline (is_shared() == False)
    # 3. oversized unshared tensor -> spills to shared memory (is_shared() == True)
    # 4. multi-tensor dict cumulative budget spill
    q_auto = queue_factory(
        TorchQueue,
        capacity=8,
        slot_size=4096,
        tensor_mode="auto",
        inline_max_bytes=2048,
    )
    p_shared = torch.ones(8, dtype=torch.float32).share_memory_()
    p_small = torch.arange(16, dtype=torch.float32)  # 64 B -> inline
    p_big = torch.arange(4096, dtype=torch.float32)  # 16 KiB -> spills to shared

    q_auto.put(p_shared)
    q_auto.put(p_small)
    q_auto.put(p_big)
    q_auto.put(
        {
            "a": torch.ones(256, dtype=torch.float32),  # 1024 B -> inline
            "b": torch.ones(256, dtype=torch.float32),  # 1024 B -> inline (total 2048)
            "c": torch.ones(256, dtype=torch.float32),  # exceeds 2048 -> spills to shared
        }
    )

    g_shared = q_auto.get()
    g_small = q_auto.get()
    g_big = q_auto.get()
    g_dict = q_auto.get()

    assert g_shared.is_shared() is True
    assert g_small.is_shared() is False and torch.equal(g_small, p_small)
    assert g_big.is_shared() is True and torch.equal(g_big, p_big)
    assert g_dict["a"].is_shared() is False
    assert g_dict["b"].is_shared() is False
    assert g_dict["c"].is_shared() is True


class _ToyTensorDataset:
    def __init__(self, count: int) -> None:
        self.count = count

    def __len__(self) -> int:
        return self.count

    def __getitem__(self, idx: int) -> tuple[Any, int]:
        import torch

        return torch.full((4,), float(idx), dtype=torch.float32), idx


@pytest.mark.skipif(not _HAS_TORCH, reason="PyTorch is not installed")
@pytest.mark.process
@pytest.mark.parametrize("tensor_mode", ["shared", "auto"])
def test_torch_dataloader_integration_and_early_break_cleanup(
    tensor_mode: str,
) -> None:
    import torch
    from torch.utils.data import DataLoader

    mp_ctx = get_torch_context(
        "spawn",
        capacity=32,
        slot_size=16_384,
        tensor_mode=tensor_mode,  # type: ignore[arg-type]
    )
    assert isinstance(mp_ctx, TorchMultiprocessingContext)
    assert mp_ctx.get_start_method() == "spawn"
    assert mp_ctx.get_context() is mp_ctx
    assert isinstance(mp_ctx.get_context("spawn"), TorchMultiprocessingContext)

    dataset: Any = _ToyTensorDataset(24)
    loader = DataLoader(
        dataset,
        batch_size=4,
        num_workers=2,
        multiprocessing_context=mp_ctx,
        shuffle=False,
    )

    seen_indices: list[int] = []
    for batch_x, batch_y in loader:
        assert batch_x.shape == (4, 4)
        for row_idx in range(batch_y.shape[0]):
            expected = float(batch_y[row_idx].item())
            assert torch.all(batch_x[row_idx] == expected)
            seen_indices.append(int(batch_y[row_idx].item()))
    assert seen_indices == list(range(24))

    # Early break + iterator teardown must not hang or leak shm handles
    loader_iter = iter(loader)
    first_x, first_y = next(loader_iter)
    assert first_x.shape == (4, 4)
    assert first_y.tolist() == [0, 1, 2, 3]
    del loader_iter
    gc.collect()
