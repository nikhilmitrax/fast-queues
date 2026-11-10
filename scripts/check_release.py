"""Validate the version/tag and the complete macOS arm64 release asset set."""

import argparse
from email.parser import BytesParser
from pathlib import Path, PurePosixPath
import struct
import tarfile
import tomllib
import zipfile


ROOT = Path(__file__).resolve().parents[1]
PYTHON_TAGS = ("cp311", "cp312", "cp313", "cp314")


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


def check_macho(data: bytes) -> None:
    magic, cpu, _, _, commands, _, _, _ = struct.unpack_from("<8I", data)
    require(magic == 0xFEEDFACF and cpu == 0x0100000C, "expected an arm64 Mach-O extension")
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


def check_dist(directory: Path, version: str) -> None:
    prefix = f"fast_multiprocessing-{version}"
    wheels = {f"{prefix}-{tag}-{tag}-macosx_11_0_arm64.whl" for tag in PYTHON_TAGS}
    sdist = f"{prefix}.tar.gz"
    actual = {path.name for path in directory.iterdir() if path.is_file()}
    require(
        actual - {"SHA256SUMS"} == wheels | {sdist},
        "expected four CPython wheels and one sdist",
    )
    for filename in sorted(wheels):
        with zipfile.ZipFile(directory / filename) as archive:
            names = set(archive.namelist())
            info = f"{prefix}.dist-info"
            required = {
                "fast_multiprocessing/__init__.py",
                "fast_multiprocessing/_rust.pyi",
                "fast_multiprocessing/py.typed",
                f"{info}/licenses/LICENSE",
            }
            require(required <= names, f"missing package files in {filename}")
            extensions = [
                name for name in names
                if name.startswith("fast_multiprocessing/_rust.") and name.endswith(".so")
            ]
            require(len(extensions) == 1, f"expected one native extension in {filename}")
            check_macho(archive.read(extensions[0]))
            check_metadata(archive.read(f"{info}/METADATA"), version)

    with tarfile.open(directory / sdist) as archive:
        names = {name.removeprefix(f"{prefix}/") for name in archive.getnames()}
        required = {
            "Cargo.toml", "Cargo.lock", "pyproject.toml", "LICENSE", "README.md",
            "CHANGELOG.md", "CONTRIBUTING.md", "src/lib.rs", "docs/releasing.md",
            "python/fast_multiprocessing/__init__.py",
            "python/fast_multiprocessing/_rust.pyi",
            "python/fast_multiprocessing/py.typed", "tests/test_queue_basic.py",
            "benchmarks/bench_batch.py", "examples/spawn_queue.py",
            "scripts/check_release.py",
        }
        require(required <= names, f"missing source files: {sorted(required - names)}")
        allowed = {"src", "python", "tests", "benchmarks", "examples", "scripts", "docs"}
        for name in names:
            path = PurePosixPath(name)
            require(not path.is_absolute() and ".." not in path.parts, "unsafe archive path")
            require(
                len(path.parts) == 1 or path.parts[0] in allowed,
                f"unexpected source path: {name}",
            )
            require(
                not any(part in {"__pycache__", "target", ".venv", ".worktrees"} for part in path.parts),
                f"generated file in sdist: {name}",
            )
            require(
                path.suffix not in {".so", ".pyc", ".pyo"},
                f"binary in sdist: {name}",
            )
        metadata = archive.extractfile(f"{prefix}/PKG-INFO")
        require(metadata is not None, "missing source metadata")
        check_metadata(metadata.read(), version)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="release tag, which must equal v<Cargo version>")
    parser.add_argument("--dist-dir", type=Path, help="check the full release asset set")
    args = parser.parse_args()
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text())["package"]
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    require("version" in project.get("dynamic", []), "Python version must come from Cargo.toml")
    version = cargo["version"]
    if args.tag is not None:
        require(args.tag == f"v{version}", f"expected release tag v{version}, got {args.tag}")
    if args.dist_dir is not None:
        check_dist(args.dist_dir, version)
    print(f"Release checks passed for {version}")


if __name__ == "__main__":
    main()
