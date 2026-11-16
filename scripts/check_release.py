"""Validate the version/tag and the Linux x86-64 + macOS arm64 release asset set."""

import argparse
from email.parser import BytesParser
from pathlib import Path, PurePosixPath
import re
import struct
import tarfile
import tomllib
import zipfile


ROOT = Path(__file__).resolve().parents[1]
PYTHON_TAGS = ("cp311", "cp312", "cp313", "cp314")
LINUX_WHEEL_RE = re.compile(
    r"^fast_multiprocessing-(?P<version>[^-]+)-(?P<py>cp3\d+)-(?P=py)-manylinux_[0-9]+_[0-9]+_x86_64(?:\.manylinux2014_x86_64)?\.whl$"
)
MACOS_WHEEL_RE = re.compile(
    r"^fast_multiprocessing-(?P<version>[^-]+)-(?P<py>cp3\d+)-(?P=py)-macosx_11_0_arm64\.whl$"
)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def check_metadata(data: bytes, version: str) -> None:
    metadata = BytesParser().parsebytes(data)
    require(metadata["Name"] == "fast-multiprocessing", "unexpected package name")
    require(metadata["Version"] == version, "archive version differs from Cargo.toml")
    python_range = set(metadata["Requires-Python"].replace(" ", "").split(","))
    require(python_range == {">=3.11", "<3.15"}, "unexpected Python support range")
    require(not metadata.get_all("Requires-Dist"), "unexpected runtime dependencies")
    classifiers = set(metadata.get_all("Classifier") or ())
    require(
        "Operating System :: POSIX :: Linux" in classifiers,
        "missing Linux classifier in metadata",
    )
    require(
        "Operating System :: MacOS" in classifiers,
        "missing macOS classifier in metadata",
    )


def check_macho_arm64(data: bytes) -> None:
    require(len(data) >= 32, "truncated Mach-O binary")
    magic, cpu, _, _, commands, _, _, _ = struct.unpack_from("<8I", data)
    require(
        magic == 0xFEEDFACF and cpu == 0x0100000C,
        "expected an arm64 Mach-O extension",
    )
    offset = 32
    for _ in range(commands):
        command, size = struct.unpack_from("<2I", data, offset)
        require(size >= 8 and offset + size <= len(data), "invalid Mach-O load command")
        if command == 2:  # LC_SYMTAB; macOS dyld requires pointer alignment.
            _, _, strings_offset, _ = struct.unpack_from("<4I", data, offset + 8)
            require(strings_offset % 8 == 0, "misaligned Mach-O LINKEDIT string pool")
            return
        offset += size
    raise ValueError("missing Mach-O symbol table")


def check_elf_x86_64(data: bytes) -> None:
    require(len(data) >= 64, "truncated ELF binary")
    require(data[:4] == b"\x7fELF", "expected an ELF extension")
    ei_class = data[4]
    ei_data = data[5]
    require(ei_class == 2 and ei_data == 1, "expected 64-bit little-endian ELF")
    e_type, e_machine = struct.unpack_from("<2H", data, 16)
    require(e_type == 3, f"expected ET_DYN shared object, got e_type={e_type}")
    require(e_machine == 62, f"expected EM_X86_64 (62), got e_machine={e_machine}")


def check_wheel_archive(path: Path, version: str, platform_kind: str) -> None:
    prefix = f"fast_multiprocessing-{version}"
    with zipfile.ZipFile(path) as archive:
        names = set(archive.namelist())
        info = f"{prefix}.dist-info"
        required = {
            "fast_multiprocessing/__init__.py",
            "fast_multiprocessing/_object_queue.py",
            "fast_multiprocessing/_rust.pyi",
            "fast_multiprocessing/_torch_queue.py",
            "fast_multiprocessing/py.typed",
            f"{info}/licenses/LICENSE",
        }
        require(required <= names, f"missing package files in {path.name}")
        extensions = [
            name
            for name in names
            if name.startswith("fast_multiprocessing/_rust.") and name.endswith(".so")
        ]
        require(len(extensions) == 1, f"expected one native extension in {path.name}")
        ext_bytes = archive.read(extensions[0])
        if platform_kind == "linux-x86_64":
            check_elf_x86_64(ext_bytes)
        elif platform_kind == "macos-arm64":
            check_macho_arm64(ext_bytes)
        else:
            raise ValueError(f"unknown platform_kind {platform_kind}")
        check_metadata(archive.read(f"{info}/METADATA"), version)


def expected_sdist_sources(root: Path = ROOT) -> set[str]:
    cargo = tomllib.loads((root / "Cargo.toml").read_text())
    maturin = tomllib.loads((root / "pyproject.toml").read_text())["tool"]["maturin"]
    patterns = list(cargo["package"]["include"])
    patterns.extend(
        entry["path"] for entry in maturin["include"] if entry["format"] == "sdist"
    )
    excludes = list(maturin.get("exclude", ()))
    inputs: set[str] = set()
    for pattern in patterns:
        for path in root.glob(pattern.lstrip("/")):
            relative = path.relative_to(root)
            if path.is_file() and not any(relative.match(p) for p in excludes):
                inputs.add(relative.as_posix())
    return inputs


def check_sdist_archive(path: Path, version: str) -> None:
    prefix = f"fast_multiprocessing-{version}"
    with tarfile.open(path) as archive:
        names = {name.removeprefix(f"{prefix}/") for name in archive.getnames()}
        required = {
            "Cargo.toml",
            "Cargo.lock",
            "pyproject.toml",
            "LICENSE",
            "README.md",
            "CHANGELOG.md",
            "CONTRIBUTING.md",
            "src/buffer.rs",
            "src/claims.rs",
            "src/error.rs",
            "src/fixed_queue.rs",
            "src/fixed_spsc_queue.rs",
            "src/fixed_spsc_ring.rs",
            "src/layout.rs",
            "src/lib.rs",
            "src/py_common.rs",
            "src/queue.rs",
            "src/ring.rs",
            "src/shared_memory.rs",
            "src/spsc_queue.rs",
            "src/spsc_ring.rs",
            "src/sync.rs",
            "src/test_hooks.rs",
            "src/tests_loom.rs",
            "src/tests_miri.rs",
            "src/tests_proptest.rs",
            "src/wait.rs",
            "docs/releasing.md",
            "docs/usage.md",
            "python/fast_multiprocessing/__init__.py",
            "python/fast_multiprocessing/_object_queue.py",
            "python/fast_multiprocessing/_rust.pyi",
            "python/fast_multiprocessing/_torch_queue.py",
            "python/fast_multiprocessing/py.typed",
            "tests/conftest.py",
            "tests/test_benchmark_harness.py",
            "tests/test_contract_matrix.py",
            "tests/test_contracts_docs_and_packaging.py",
            "tests/test_ffi_and_lifetimes.py",
            "tests/test_process_and_signals.py",
            "tests/test_stateful_model.py",
            "tests/test_torch_queue.py",
            "benchmarks/_common.py",
            "benchmarks/bench_batch.py",
            "benchmarks/bench_fixed_spsc_sweep.py",
            "benchmarks/bench_get_into.py",
            "benchmarks/bench_idle_cpu.py",
            "benchmarks/bench_payload_sweep.py",
            "benchmarks/bench_put_from.py",
            "benchmarks/bench_queues.py",
            "benchmarks/bench_torch.py",
            "benchmarks/run_release_matrix.py",
            "examples/fixed_spsc_batch.py",
            "examples/spawn_queue.py",
            "scripts/check_release.py",
            "scripts/verify.py",
        }
        expected = expected_sdist_sources(ROOT)
        missing = sorted((required | expected) - names)
        require(not missing, f"missing source files: {missing}")
        for rel_name in sorted(expected):
            member = archive.extractfile(f"{prefix}/{rel_name}")
            require(member is not None, f"missing source file in sdist: {rel_name}")
            require(
                member.read() == (ROOT / rel_name).read_bytes(),
                f"stale source file in sdist: {rel_name}",
            )
        allowed = {"src", "python", "tests", "benchmarks", "examples", "scripts", "docs"}
        for name in names:
            rel = PurePosixPath(name)
            require(not rel.is_absolute() and ".." not in rel.parts, "unsafe archive path")
            require(
                len(rel.parts) == 1 or rel.parts[0] in allowed,
                f"unexpected source path: {name}",
            )
            require(
                not any(
                    part in {"__pycache__", "target", ".venv", ".worktrees", "output", "tools"}
                    for part in rel.parts
                ),
                f"generated or non-release file in sdist: {name}",
            )
            require(
                rel.suffix not in {".so", ".pyc", ".pyo", ".s"},
                f"binary or assembly artifact in sdist: {name}",
            )
        metadata = archive.extractfile(f"{prefix}/PKG-INFO")
        require(metadata is not None, "missing source metadata")
        check_metadata(metadata.read(), version)


def check_dist(directory: Path, version: str, platform_selection: str = "all") -> None:
    prefix = f"fast_multiprocessing-{version}"
    sdist_name = f"{prefix}.tar.gz"
    files = {path.name for path in directory.iterdir() if path.is_file()} - {"SHA256SUMS"}

    require(sdist_name in files, f"missing sdist {sdist_name}")
    check_sdist_archive(directory / sdist_name, version)

    wheel_files = sorted(files - {sdist_name})
    linux_py_tags: set[str] = set()
    macos_py_tags: set[str] = set()

    for filename in wheel_files:
        m_linux = LINUX_WHEEL_RE.match(filename)
        m_macos = MACOS_WHEEL_RE.match(filename)
        if m_linux is not None:
            require(m_linux.group("version") == version, f"unexpected version in {filename}")
            linux_py_tags.add(m_linux.group("py"))
            check_wheel_archive(directory / filename, version, "linux-x86_64")
        elif m_macos is not None:
            require(m_macos.group("version") == version, f"unexpected version in {filename}")
            macos_py_tags.add(m_macos.group("py"))
            check_wheel_archive(directory / filename, version, "macos-arm64")
        else:
            raise ValueError(f"unexpected release asset filename: {filename}")

    expected_tags = set(PYTHON_TAGS)
    if platform_selection == "all":
        require(
            linux_py_tags == expected_tags,
            f"expected Linux x86_64 wheels for {sorted(expected_tags)}, got {sorted(linux_py_tags)}",
        )
        require(
            macos_py_tags == expected_tags,
            f"expected macOS arm64 wheels for {sorted(expected_tags)}, got {sorted(macos_py_tags)}",
        )
        require(len(wheel_files) == 8, f"expected 8 wheels total, got {len(wheel_files)}")
    elif platform_selection == "linux-x86_64":
        require(
            linux_py_tags == expected_tags and not macos_py_tags,
            f"expected 4 Linux x86_64 wheels, got linux={sorted(linux_py_tags)} macos={sorted(macos_py_tags)}",
        )
    elif platform_selection == "macos-arm64":
        require(
            macos_py_tags == expected_tags and not linux_py_tags,
            f"expected 4 macOS arm64 wheels, got macos={sorted(macos_py_tags)} linux={sorted(linux_py_tags)}",
        )
    elif platform_selection == "single-wheel":
        require(len(wheel_files) == 1, f"expected 1 wheel, got {len(wheel_files)}")
    else:
        raise ValueError(f"unknown platform selection {platform_selection}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="release tag, which must equal v<Cargo version>")
    parser.add_argument("--dist-dir", type=Path, help="check the release asset directory")
    parser.add_argument(
        "--platform",
        choices=("all", "linux-x86_64", "macos-arm64", "single-wheel"),
        default="all",
        help="expected wheel platform coverage when --dist-dir is passed",
    )
    args = parser.parse_args()
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    require("version" in project.get("dynamic", []), "Python version must come from Cargo.toml")
    version = cargo["version"]
    if args.tag is not None:
        require(args.tag == f"v{version}", f"expected release tag v{version}, got {args.tag}")
    if args.dist_dir is not None:
        check_dist(args.dist_dir, version, args.platform)
    print(f"Release checks passed for {version}")


if __name__ == "__main__":
    main()
