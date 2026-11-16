"""Contract tests for package exports, typing, docs, and release artifacts."""

from __future__ import annotations

import ast
from collections.abc import Callable
import gc
import importlib.metadata
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tarfile
import tomllib
from typing import Any
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

import fast_multiprocessing as fm
from fast_multiprocessing import (
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SlotReadView,
    SlotWriteView,
    SpscQueue,
    TorchMultiprocessingContext,
    TorchQueue,
    __version__,
    build_profile,
    get_torch_context,
)
import scripts.check_release as release_checker

pytestmark = pytest.mark.packaging

ROOT = Path(__file__).resolve().parents[1]
README_TEXT = (ROOT / "README.md").read_text(encoding="utf-8")
USAGE_TEXT = (ROOT / "docs" / "usage.md").read_text(encoding="utf-8")
VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["package"]["version"]
PREFIX = f"fast_multiprocessing-{VERSION}"
CHECK_CANDIDATE = os.environ.get("FMP_CHECK_RELEASE_CANDIDATE") == "1"

LEGACY_METHODS = (
    "put_from",
    "put_many_from",
    "put_many_from_bytes",
    "put_many_repeated",
    "get_many_into",
    "get_many_into_lengths",
    "get_many_into_count",
    "get_many_into_packed_count",
    "get_many_fixed_into_count_unchecked",
    "get_many_fixed_into_lengths_unchecked",
)

CORE_METHODS = (
    "put",
    "put_nowait",
    "get",
    "get_nowait",
    "get_into",
    "put_many",
    "get_many",
    "put_batch",
    "get_batch_into",
    "claim_get",
    "qsize",
    "empty",
    "full",
    "close",
)

_PYTHON_FENCE_RE = re.compile(r"^```python[ \t]*\n(.*?)^```[ \t]*$", re.M | re.S)
_SIG_CALL_RE = re.compile(r"(?:[a-z_]+\s*=\s*)?queue\.([a-z_]+)\((.*?)\)\s*->\s*([^\n]+)", re.S)
_MP_IMPORT_RE = re.compile(r"^\s*(?:import|from)\s+multiprocessing\b", re.M)
_TORCH_IMPORT_RE = re.compile(r"^\s*(?:import|from)\s+torch\b", re.M)
_HAS_TORCH = importlib.util.find_spec("torch") is not None

_MYPY_STRICT_SNIPPET = """from __future__ import annotations

import array
import pickle
from queue import Empty, Full

from fast_multiprocessing import (
    FixedQueue,
    FixedSpscQueue,
    ObjectQueue,
    Queue,
    SlotReadView,
    SlotWriteView,
    SpscQueue,
    TorchMultiprocessingContext,
    TorchQueue,
    __version__,
    build_profile,
    get_torch_context,
)


def exercise_all() -> None:
    version: str = __version__
    profile: str = build_profile()
    assert version and profile in {"debug", "release"}

    scratch = bytearray(64)
    packed = bytearray(64)
    lengths = array.array("Q", [0, 0])

    with Queue(capacity=4, slot_size=32, producer_claim_limit=2) as q:
        cap: int = q.capacity
        slot_sz: int = q.slot_size
        limit: int | None = q.producer_claim_limit
        is_closed: bool = q.closed
        size: int = q.qsize()
        is_empty: bool = q.empty()
        is_full: bool = q.full()
        assert cap == 4 and slot_sz == 32 and limit == 2
        assert not is_closed and size == 0 and is_empty and not is_full

        q.put(b"alpha", block=True, timeout=0.1)
        q.put_nowait(bytearray(b"beta"))
        msg: bytes = q.get(block=True, timeout=0.1)
        msg2: bytes = q.get_nowait()
        assert msg == b"alpha" and msg2 == b"beta"

        q.put(memoryview(b"gamma"))
        got_len: int = q.get_into(scratch, block=False)
        assert scratch[:got_len] == b"gamma"

        sent_many: int = q.put_many([b"one", bytearray(b"two")], block=False)
        got_many: list[bytes] = q.get_many(2, block=False)
        assert sent_many == 2 and len(got_many) == 2

        sent_batch: int = q.put_batch(packed, 2, stride=32, block=False)
        got_batch: int = q.get_batch_into(
            packed, 2, stride=32, lengths=lengths, check=True, block=False
        )
        assert sent_batch == 2 and got_batch == 2

        q.put(b"claim")
        rv: SlotReadView = q.claim_get(block=True, timeout=0.1)
        rv_bytes: int = rv.nbytes
        rv_len: int = len(rv)
        assert rv_bytes == 5 and rv_len == 5
        with rv as rview:
            mv: memoryview = rview
            assert bytes(mv) == b"claim"

        q.put(b"manual-release")
        rv2: SlotReadView = q.claim_get(block=False)
        rv2.release()

    with SpscQueue(capacity=4, slot_size=32) as sq:
        wv: SlotWriteView = sq.claim_put(5, block=True, timeout=0.1)
        w_slot: int = wv.slot_size
        w_nb: int | None = wv.nbytes
        w_len: int = len(wv)
        assert w_slot == 32 and w_nb == 5 and w_len == 5
        with wv as wview:
            wview[:] = b"spsc!"
        with sq.claim_get() as s_rview:
            assert bytes(s_rview) == b"spsc!"

        dyn_wv: SlotWriteView = sq.claim_put()
        with dyn_wv as dview:
            dview[:3] = b"dyn"
            dyn_wv.commit(3)
        assert sq.get_nowait() == b"dyn"

        abort_wv: SlotWriteView = sq.claim_put(4)
        abort_wv.abort()

    with FixedQueue(capacity=4, record_size=16, producer_claim_limit=None) as fq:
        fq_rec: int = fq.record_size
        fq_slot: int = fq.slot_size
        assert fq_rec == 16 and fq_slot == 16
        fq.put(b"0123456789abcdef")
        with fq.claim_get() as f_rview:
            assert bytes(f_rview) == b"0123456789abcdef"

    with FixedQueue(capacity=4, slot_size=16) as fq_alias:
        assert fq_alias.record_size == 16

    with FixedSpscQueue(capacity=4, record_size=16) as fsq:
        with fsq.claim_put() as fs_wview:
            fs_wview[:] = b"fedcba9876543210"
        assert fsq.get_nowait() == b"fedcba9876543210"

    with FixedSpscQueue(capacity=4, slot_size=16) as fsq_alias:
        assert fsq_alias.record_size == 16

    with ObjectQueue(capacity=4, slot_size=1024, spsc=True) as oq:
        oq_spsc: bool = oq.spsc
        oq_lim: int | None = oq.producer_claim_limit
        assert oq_spsc and oq_lim is None
        oq.put({"pb": pickle.PickleBuffer(bytearray(8))})
        item: object = oq.get()
        oq.put_nowait([1, 2, 3])
        _ = oq.get_nowait()
        _ = oq.put_many([{"a": 1}, {"b": 2}])
        objs: list[object] = oq.get_many(2)
        assert len(objs) == 2 and item is not None

    with ObjectQueue(
        capacity=4, slot_size=1024, spsc=False, producer_claim_limit=2, reductions=True
    ) as oq_mpmc:
        oq_red: bool = oq_mpmc.reductions
        assert not oq_mpmc.spsc and oq_mpmc.producer_claim_limit == 2 and oq_red

    with TorchQueue(maxsize=4, slot_size=1024, tensor_mode="auto", inline_max_bytes=256) as tq:
        tq_max: int = tq.maxsize
        tq_mode: str = tq.tensor_mode
        tq_inline: int | None = tq.inline_max_bytes
        tq.cancel_join_thread()
        tq.join_thread()
        tq.close(global_close=True)
        tq.close_global()
        assert tq_max == 4 and tq_mode == "auto" and tq_inline == 256

    tctx: TorchMultiprocessingContext = get_torch_context(
        "spawn", maxsize=4, slot_size=1024, tensor_mode="shared"
    )
    tctx_sub: TorchMultiprocessingContext = tctx.get_context("spawn")
    tctx_sm: str | None = tctx_sub.get_start_method(allow_none=True)
    with tctx_sub.Queue(4) as ctx_q:
        assert tctx_sm in (None, "spawn", "fork", "forkserver") and ctx_q.maxsize >= 4

    try:
        with Queue(capacity=2, slot_size=8) as eq:
            eq.get_nowait()
    except Empty:
        pass

    try:
        with Queue(capacity=2, slot_size=8) as flq:
            flq.put_nowait(b"1")
            flq.put_nowait(b"2")
            flq.put_nowait(b"3")
    except Full:
        pass

    try:
        with Queue(capacity=2, slot_size=8) as cq:
            cq.close()
            cq.put_nowait(b"x")
    except (RuntimeError, ValueError, BufferError):
        pass
"""


def _section(markdown: str, heading: str) -> str:
    """Read a level-two Markdown section, including any subsections."""
    match = re.search(rf"^## {heading}[^\n]*\n(.*?)(?=^## |\Z)", markdown, re.M | re.S)
    if not match:
        raise AssertionError(f"missing documentation section for {heading}")
    return match[1]


def _release_sources() -> list[str]:
    """Inventory package inputs on disk, including modules absent from Git."""
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    maturin = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["maturin"]
    patterns = list(cargo["package"]["include"])
    patterns.extend(entry["path"] for entry in maturin["include"] if entry["format"] == "sdist")
    inputs: set[str] = set()
    for pattern in patterns:
        for path in ROOT.glob(pattern.lstrip("/")):
            relative = path.relative_to(ROOT)
            if path.is_file() and not any(relative.match(p) for p in maturin["exclude"]):
                inputs.add(relative.as_posix())
    return sorted(inputs)


def _write_sdist(path: Path, sources: list[str], *, stale_member: str | None = None) -> None:
    """Write a complete, version-matched sdist fixture with an optional stale file."""
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    metadata = (
        f"Name: {project['name']}\n"
        f"Version: {VERSION}\n"
        f"Requires-Python: {project['requires-python']}\n"
        + "".join(f"Classifier: {value}\n" for value in project["classifiers"])
    ).encode()
    with tarfile.open(path, "w:gz") as archive:
        for name in [*sources, "PKG-INFO"]:
            data = metadata if name == "PKG-INFO" else (ROOT / name).read_bytes()
            if name == stale_member:
                data += b"\n// source from a different build\n"
            member = tarfile.TarInfo(f"{PREFIX}/{name}")
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))


def _signature_shape(
    fn: ast.FunctionDef,
    *,
    drop_self: bool = False,
) -> tuple[list[str], list[str], list[str], list[str | None], str | None]:
    """Normalize an AST function signature for comparison against `_rust.pyi`."""
    pos = [a.arg for a in fn.args.posonlyargs] + [a.arg for a in fn.args.args]
    if drop_self and pos and pos[0] == "self":
        pos = pos[1:]
    kwonly = [a.arg for a in fn.args.kwonlyargs]
    defaults = [ast.unparse(d) for d in fn.args.defaults]
    kw_defaults = [ast.unparse(d) if d is not None else None for d in fn.args.kw_defaults]
    ret = ast.unparse(fn.returns) if fn.returns is not None else None
    return pos, kwonly, defaults, kw_defaults, ret


def _stub_queue_methods() -> dict[str, dict[str, ast.FunctionDef]]:
    """Parse `_rust.pyi` class methods keyed by class and method name."""
    stub_path = Path(fm.__file__).resolve().parent / "_rust.pyi"
    tree = ast.parse(stub_path.read_text(encoding="utf-8"))
    methods: dict[str, dict[str, ast.FunctionDef]] = {}
    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            methods[node.name] = {
                item.name: item for item in node.body if isinstance(item, ast.FunctionDef)
            }
    return methods


# ---------------------------------------------------------------------------
# Public API exports, unified queue interface, stub AST & release checks
# ---------------------------------------------------------------------------


def test_public_exports_and_version() -> None:
    assert set(fm.__all__) == {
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
    }
    assert isinstance(__version__, str)
    assert __version__
    assert build_profile() in {"debug", "release"}
    assert SlotReadView is not None
    assert SlotWriteView is not None


def test_unified_surface_on_all_native_queues(queue_factory: Callable[..., Any]) -> None:
    instances = [
        queue_factory(Queue, capacity=2, slot_size=16),
        queue_factory(SpscQueue, capacity=2, slot_size=16),
        queue_factory(FixedQueue, capacity=2, record_size=16),
        queue_factory(FixedSpscQueue, capacity=2, record_size=16),
    ]
    for q in instances:
        for method in CORE_METHODS:
            assert hasattr(q, method), f"{type(q).__name__} missing {method}"
        for legacy in LEGACY_METHODS:
            assert not hasattr(q, legacy), f"{type(q).__name__} still exposes legacy method {legacy}"

    assert hasattr(instances[1], "claim_put")
    assert hasattr(instances[3], "claim_put")
    assert not hasattr(instances[0], "claim_put")
    assert not hasattr(instances[2], "claim_put")


def test_object_queue_exported_and_functional(queue_factory: Callable[..., Any]) -> None:
    with queue_factory(ObjectQueue, capacity=4, slot_size=1024) as oq:
        assert oq.capacity == 4
        assert oq.slot_size == 1024
        oq.put({"ok": True})
        assert oq.get() == {"ok": True}


def test_type_stub_and_release_checker_dual_platform_validation() -> None:
    stub_classes = _stub_queue_methods()
    for cls_name in ("Queue", "SpscQueue", "FixedQueue", "FixedSpscQueue"):
        assert cls_name in stub_classes
        for method in CORE_METHODS:
            assert method in stub_classes[cls_name], f"{cls_name} missing {method} in _rust.pyi"
        for legacy in LEGACY_METHODS:
            assert legacy not in stub_classes[cls_name], f"{cls_name} exposes legacy {legacy}"
    if "_QueueBase" in stub_classes:
        for legacy in LEGACY_METHODS:
            assert legacy not in stub_classes["_QueueBase"]

    assert "claim_put" in stub_classes["SpscQueue"]
    assert "claim_put" in stub_classes["FixedSpscQueue"]
    assert "claim_put" not in stub_classes["Queue"]
    assert "claim_put" not in stub_classes["FixedQueue"]

    assert set(stub_classes["SlotReadView"]) == {
        "nbytes",
        "release",
        "__len__",
        "__enter__",
        "__exit__",
    }
    assert set(stub_classes["SlotWriteView"]) == {
        "slot_size",
        "nbytes",
        "commit",
        "abort",
        "__len__",
        "__enter__",
        "__exit__",
    }
    assert hasattr(SlotReadView, "nbytes")
    assert not hasattr(SlotReadView, "length")
    assert hasattr(SlotWriteView, "slot_size")
    assert hasattr(SlotWriteView, "nbytes")
    assert not hasattr(SlotWriteView, "capacity")

    # Validate Linux x86_64 manylinux and macOS arm64 wheel naming + ELF64 EM_X86_64 checks.
    assert release_checker.LINUX_WHEEL_RE.match(
        f"fast_multiprocessing-{__version__}-cp313-cp313-manylinux_2_28_x86_64.whl"
    )
    assert release_checker.MACOS_WHEEL_RE.match(
        f"fast_multiprocessing-{__version__}-cp313-cp313-macosx_11_0_arm64.whl"
    )
    elf_x86_64 = bytearray(64)
    elf_x86_64[0:6] = b"\x7fELF\x02\x01"
    struct.pack_into("<2H", elf_x86_64, 16, 3, 62)  # ET_DYN, EM_X86_64
    release_checker.check_elf_x86_64(bytes(elf_x86_64))

    elf_arm64 = bytearray(elf_x86_64)
    struct.pack_into("<2H", elf_arm64, 16, 3, 183)  # EM_AARCH64 rejected for x86_64 wheel
    with pytest.raises(ValueError, match="EM_X86_64"):
        release_checker.check_elf_x86_64(bytes(elf_arm64))


# ---------------------------------------------------------------------------
# Documentation and benchmark methodology claim checks
# ---------------------------------------------------------------------------


def test_multiworker_tables_identify_roundtrip_measurement_topology() -> None:
    performance = _section(README_TEXT, "Performance")
    captions: list[str] = []
    for paragraph in re.split(r"\n\s*\n", performance):
        if paragraph.startswith("|"):
            captions.append(paragraph.splitlines()[0].lower())
        elif not paragraph.startswith("#"):
            captions.append(" ".join(paragraph.lower().split()))
    rtt = r"\b(?:rtt|round.trip|ping.pong)\b"
    pair = (
        r"\b(?:spsc|1p\s*(?:[-=]>|/|→)\s*1c|"
        r"(?:one|single) (?:requester|echo worker)|one.to.one|two.process)\b"
    )
    assert any(re.search(rtt, p) and re.search(pair, p) for p in captions), (
        "identify the one-requester, one-echo topology in the RTT methodology or table headers"
    )


def test_claim_bandwidth_in_headline_is_labeled_as_logical() -> None:
    performance = _section(README_TEXT, "Performance")
    blocks = re.split(r"\n\s*\n", performance)
    for index, block in enumerate(blocks):
        if not block.startswith("|"):
            continue
        header, *rows = block.splitlines()
        for row in rows:
            if "claim_get" in row and "GiB/s" in row:
                notes = [
                    p
                    for p in blocks[max(0, index - 1) : index + 2]
                    if not p.startswith("|") and re.search(r"claim|zero.copy", p, re.I)
                ]
                context = " ".join([row, header, *notes]).lower()
                assert re.search(
                    r"logical|nominal|equivalent|effective payload", context
                ), "label the claim rate derived from nominal payload size"


def test_object_queue_documents_pickle_trust_boundary() -> None:
    guide = " ".join(_section(USAGE_TEXT, r"`?ObjectQueue").lower().split())
    assert re.search(r"trust", guide), "identify who may supply pickled objects"
    assert re.search(
        r"execut\w* (?:arbitrary |python )?code|code execution", guide
    ), "explain what can happen in the receiving process"


def test_object_queue_documents_send_and_receive_copies() -> None:
    guide = " ".join(_section(USAGE_TEXT, r"`?ObjectQueue").lower().split())
    for source, content in (("usage guide", guide), ("class docstring", ObjectQueue.__doc__ or "")):
        normalized = " ".join(content.lower().split())
        assert not re.search(
            r"serializ\w* directly into (?:a |the )?(?:shared.memory )?slot", normalized
        ), f"{source} falsely claims direct serialization into shared-memory slot"

    assert re.search(
        r"pickle\.dumps|(?:temporary|intermediate|serialized) (?:pickle|bytes|buffer)", guide
    ), "describe the intermediate serialized bytes on the send path"

    copied = r"\b(?:copied|copies|(?<!-)copy|owned)\b"
    buffer = r"\b(?:bytearrays?|buffers?|out.of.band)\b"
    assert re.search(
        rf"{copied}[^.]{{0,90}}{buffer}|{buffer}[^.]{{0,90}}{copied}", guide
    ), "describe the lifetime and copy of received out-of-band buffers"


@pytest.mark.skipif(
    os.environ.get("FMP_CHECK_PUBLIC_INDEX") != "1",
    reason="opt-in release check requires public PyPI access",
)
def test_documented_public_install_has_a_downloadable_release_wheel() -> None:
    install = _section(README_TEXT, "Install")
    if not re.search(r"^\s*(?:python[\d.]* -m )?pip[\d.]* install fast-multiprocessing\s*$", install, re.M):
        pytest.skip("the installation guide does not direct users to plain pip install")
    if re.search(r"(?:--index-url|PIP_INDEX_URL)", install):
        pytest.skip("installation guide configures an explicit package index")
    url = f"https://pypi.org/pypi/fast-multiprocessing/{VERSION}/json"
    try:
        with urlopen(url, timeout=10) as response:
            files = json.load(response)["urls"]
    except HTTPError as exc:
        if exc.code != 404:
            raise
        pytest.fail(f"README directs users to public PyPI, which has no {VERSION} release")
    assert any(
        f["packagetype"] == "bdist_wheel" and not f["yanked"] for f in files
    ), f"no installable public wheel for {VERSION}"


# ---------------------------------------------------------------------------
# Release artifact and benchmark sdist layout checks
# ---------------------------------------------------------------------------


def test_checker_rejects_a_stale_source_in_an_otherwise_valid_sdist(tmp_path: Path) -> None:
    sources = _release_sources()
    archive = tmp_path / f"{PREFIX}.tar.gz"
    _write_sdist(archive, sources)
    release_checker.check_sdist_archive(archive, VERSION)

    _write_sdist(archive, sources, stale_member="src/ring.rs")
    with pytest.raises(ValueError):
        release_checker.check_sdist_archive(archive, VERSION)


def test_checker_rejects_an_sdist_missing_a_required_rust_module(tmp_path: Path) -> None:
    sources = _release_sources()
    sources.remove("src/ring.rs")
    archive = tmp_path / f"{PREFIX}.tar.gz"
    _write_sdist(archive, sources)
    with pytest.raises(ValueError):
        release_checker.check_sdist_archive(archive, VERSION)


@pytest.mark.skipif(not CHECK_CANDIDATE, reason="opt-in check of the local release candidate")
def test_local_candidate_sdist_matches_checkout() -> None:
    path = ROOT / "dist" / f"{PREFIX}.tar.gz"
    assert path.is_file(), f"missing release candidate {path}"
    with tarfile.open(path) as archive:
        members = set(archive.getnames())
        absent: list[str] = []
        stale: list[str] = []
        for name in _release_sources():
            member = f"{PREFIX}/{name}"
            if member not in members:
                absent.append(name)
            else:
                extracted = archive.extractfile(member)
                assert extracted is not None
                if extracted.read() != (ROOT / name).read_bytes():
                    stale.append(name)
    assert not (absent or stale), f"missing files: {absent}\nstale files: {stale}"


@pytest.mark.skipif(not CHECK_CANDIDATE, reason="opt-in check of the commit to be tagged")
def test_checkout_release_inputs_match_head() -> None:
    if not (ROOT / ".git").exists():
        pytest.skip("source archive has no Git commit to tag")
    output = subprocess.check_output(
        ["git", "ls-tree", "-r", "-z", "--name-only", "HEAD"], cwd=ROOT
    )
    tracked = set(output.decode().split("\0"))
    inputs = set(_release_sources())
    missing = sorted(inputs - tracked)
    diff = subprocess.check_output(["git", "diff", "--name-only", "-z", "HEAD"], cwd=ROOT)
    modified = sorted(inputs.intersection(diff.decode().split("\0")))
    assert not (missing or modified), f"absent from HEAD: {missing}\ndifferent in HEAD: {modified}"


def test_matrix_writes_results_in_fresh_sdist_layout(tmp_path: Path) -> None:
    (tmp_path / "benchmarks").mkdir()
    shutil.copy(ROOT / "Cargo.toml", tmp_path)
    for name in ("_common.py", "run_release_matrix.py"):
        shutil.copy(ROOT / "benchmarks" / name, tmp_path / "benchmarks")
    record = {"queue": "test", "cpu_percent_of_one_core": 0.5}
    (tmp_path / "benchmarks" / "bench_idle_cpu.py").write_text(
        f"print({json.dumps([record])!r})\n", encoding="utf-8"
    )
    proc = subprocess.run(
        [sys.executable, "benchmarks/run_release_matrix.py", "1", "idle-cpu"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout
    report = tmp_path / "benchmarks" / "results" / f"release-{VERSION}-idle-cpu.json"
    results = json.loads(report.read_text(encoding="utf-8"))
    assert results["repeats"] == 1
    assert results["runs"] == [[record]]
    assert results["summary"][0]["metrics"]["cpu_percent_of_one_core"]["median"] == 0.5


# ---------------------------------------------------------------------------
# Stubtest, mypy --strict, executable docs, and package metadata contracts
# ---------------------------------------------------------------------------


def test_stubtest_matches_compiled_extension() -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "mypy.stubtest", "fast_multiprocessing._rust"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"stubtest failed:\n{proc.stdout}\n{proc.stderr}"


def test_mypy_strict_typechecks_comprehensive_api_snippet(tmp_path: Path) -> None:
    snippet_path = tmp_path / "api_typecheck.py"
    snippet_path.write_text(_MYPY_STRICT_SNIPPET, encoding="utf-8")
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",
            "--strict",
            "--cache-dir",
            str(tmp_path / ".mypy_cache"),
            str(snippet_path),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"mypy --strict failed:\n{proc.stdout}\n{proc.stderr}"


def _verify_signature_block(code: str, doc_label: str, stub_methods: dict[str, ast.FunctionDef]) -> None:
    """Validate pseudo-signature blocks in docs against `_rust.pyi` signatures."""
    matches = list(_SIG_CALL_RE.finditer(code))
    assert matches, f"{doc_label} failed Python parsing and is not a signature block"
    leftover = _SIG_CALL_RE.sub("", code).strip()
    assert not leftover, f"{doc_label} has unexpected non-signature content: {leftover!r}"
    for sig_match in matches:
        method, params, ret = sig_match.group(1), sig_match.group(2), sig_match.group(3).strip()
        parsed_fn = ast.parse(f"def {method}({params}) -> {ret}: ...").body[0]
        assert isinstance(parsed_fn, ast.FunctionDef)
        assert method in stub_methods, f"{doc_label} references unknown method {method}"
        assert _signature_shape(parsed_fn) == _signature_shape(
            stub_methods[method], drop_self=True
        ), f"{doc_label} signature mismatch for {method}"


def test_docs_python_code_blocks_execute_and_match_api(tmp_path: Path) -> None:
    stub_methods = _stub_queue_methods()["Queue"]
    total_blocks = 0

    for doc_name, text in (("README.md", README_TEXT), ("docs/usage.md", USAGE_TEXT)):
        matches = list(_PYTHON_FENCE_RE.finditer(text))
        assert matches, f"expected fenced python blocks in {doc_name}"
        for idx, match in enumerate(matches, 1):
            total_blocks += 1
            line_no = text.count("\n", 0, match.start()) + 1
            doc_label = f"{doc_name}:{line_no} (block {idx})"
            code = match.group(1)

            try:
                tree = ast.parse(code, filename=doc_label)
            except SyntaxError:
                _verify_signature_block(code, doc_label, stub_methods)
                continue

            has_torch_import = bool(_TORCH_IMPORT_RE.search(code))
            if has_torch_import and not _HAS_TORCH:
                continue

            if "if __name__" in code or _MP_IMPORT_RE.search(code) or has_torch_import:
                script = tmp_path / f"doc_{total_blocks}.py"
                script.write_text(code, encoding="utf-8")
                proc = subprocess.run(
                    [sys.executable, str(script)],
                    cwd=ROOT,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                assert proc.returncode == 0, f"{doc_label} failed:\n{proc.stdout}\n{proc.stderr}"
            elif "spsc_queue." in code and "import" not in code:
                with SpscQueue(capacity=4, slot_size=256) as spsc_queue:
                    def format_into(dst: memoryview) -> int:
                        dst[:3] = b"abc"
                        return 3

                    namespace: dict[str, Any] = {
                        "spsc_queue": spsc_queue,
                        "format_into": format_into,
                    }
                    exec(compile(tree, doc_label, "exec"), namespace)
                    assert spsc_queue.get_nowait()[:5] == b"hello"
                    assert spsc_queue.get_nowait() == b"abc"
            elif "queue." in code and "import" not in code:
                with Queue(capacity=4, slot_size=16) as queue:
                    queue.put(b"hello")
                    namespace = {"queue": queue}
                    exec(compile(tree, doc_label, "exec"), namespace)
                    assert namespace["header_byte"] == ord("h")
            else:
                try:
                    exec(compile(tree, doc_label, "exec"), {})
                finally:
                    gc.collect()

    assert total_blocks >= 10


def test_package_metadata_has_zero_runtime_dependencies() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["name"] == "fast-multiprocessing"
    assert project["requires-python"] == ">=3.11,<3.15"
    assert "version" in project.get("dynamic", [])
    assert project.get("dependencies", []) == []

    try:
        dist = importlib.metadata.distribution("fast-multiprocessing")
    except importlib.metadata.PackageNotFoundError:
        dist = None

    if dist is not None:
        requires_dist = dist.metadata.get_all("Requires-Dist") or []
        assert requires_dist == []
        assert not dist.requires
        assert dist.metadata["Name"] == "fast-multiprocessing"
        assert dist.version == __version__
