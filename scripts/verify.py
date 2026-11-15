"""Local and CI multi-tier verification runner for fast-multiprocessing."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from dataclasses import dataclass
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Step:
    """A single named verification step."""

    name: str
    action: Callable[[], int]


def resolve_version(root: Path = ROOT) -> str:
    """Resolve the package version from pyproject.toml or dynamic Cargo.toml."""
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    version = project.get("version")
    if isinstance(version, str) and version:
        return version
    cargo = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))["package"]
    return str(cargo["version"])


def _run_cmd(
    cmd: Sequence[str],
    *,
    base_env: dict[str, str],
    extra_env: dict[str, str] | None = None,
) -> int:
    """Run one subprocess command with live streaming output."""
    env = dict(base_env)
    env_prefix = ""
    if extra_env:
        env.update(extra_env)
        env_prefix = " ".join(f"{k}={shlex.quote(v)}" for k, v in extra_env.items()) + " "
    print(f"  $ {env_prefix}{shlex.join(cmd)}", flush=True)
    try:
        proc = subprocess.run(cmd, cwd=ROOT, env=env, check=False)
    except FileNotFoundError as exc:
        print(f"[ERROR] Command not found: {exc.filename}", file=sys.stderr, flush=True)
        return 127
    return proc.returncode


def _cmd_step(
    name: str,
    cmd: Sequence[str],
    *,
    base_env: dict[str, str],
    extra_env: dict[str, str] | None = None,
) -> Step:
    """Build a verification step that runs a single command."""

    def _run() -> int:
        return _run_cmd(cmd, base_env=base_env, extra_env=extra_env)

    return Step(name=name, action=_run)


def _packaging_step(python_exe: str, base_env: dict[str, str], *, keep_dist: bool) -> Step:
    """Run example scripts, build wheel + sdist, and execute scripts/check_release.py."""

    def _run() -> int:
        examples_dir = ROOT / "examples"
        if examples_dir.is_dir():
            for example in sorted(examples_dir.glob("*.py")):
                rc = _run_cmd([python_exe, str(example)], base_env=base_env)
                if rc != 0:
                    return rc

        dist_dir = Path(tempfile.mkdtemp(prefix="fmp-verify-dist-"))
        try:
            version = resolve_version(ROOT)
            commands = [
                [
                    python_exe,
                    "-m",
                    "maturin",
                    "build",
                    "--release",
                    "--locked",
                    "--out",
                    str(dist_dir),
                    "--interpreter",
                    python_exe,
                ],
                [
                    python_exe,
                    "-m",
                    "maturin",
                    "sdist",
                    "--out",
                    str(dist_dir),
                ],
                [
                    python_exe,
                    str(ROOT / "scripts" / "check_release.py"),
                    "--tag",
                    f"v{version}",
                    "--dist-dir",
                    str(dist_dir),
                    "--platform",
                    "single-wheel",
                ],
            ]
            for cmd in commands:
                rc = _run_cmd(cmd, base_env=base_env)
                if rc != 0:
                    return rc
            return 0
        finally:
            if keep_dist:
                print(f"  [INFO] Kept built distribution artifacts in: {dist_dir}", flush=True)
            else:
                shutil.rmtree(dist_dir, ignore_errors=True)

    return Step(
        name="Examples, wheel/sdist build, and release artifact checks",
        action=_run,
    )


def _mutants_step(base_env: dict[str, str]) -> Step:
    """Run cargo +stable mutants when cargo-mutants is installed on PATH."""

    def _run() -> int:
        if shutil.which("cargo-mutants") is None:
            print(
                "  [NOTICE] cargo-mutants is not installed on PATH; skipping optional local mutation testing.",
                flush=True,
            )
            return 0
        return _run_cmd(["cargo", "+stable", "mutants"], base_env=base_env)

    return Step(name="Mutation testing (cargo +stable mutants)", action=_run)


def build_steps(
    tier: str,
    *,
    python_exe: str,
    keep_dist: bool,
) -> list[Step]:
    """Construct the ordered verification steps for the requested tier."""
    base_env = dict(os.environ)
    base_env["PYTHON"] = python_exe
    base_env.setdefault("PYO3_PYTHON", python_exe)

    if tier == "fast":
        return [
            _cmd_step(
                "Rust format check",
                ["cargo", "+stable", "fmt", "--check"],
                base_env=base_env,
            ),
            _cmd_step(
                "Rust clippy (default features)",
                ["cargo", "+stable", "clippy", "--locked", "--all-targets", "--", "-D", "warnings"],
                base_env=base_env,
            ),
            _cmd_step(
                "Rust unit tests",
                ["cargo", "+stable", "test", "--locked"],
                base_env=base_env,
            ),
            _cmd_step(
                "Python fast suite (Hypothesis fast profile)",
                [python_exe, "-m", "pytest", "-m", "not slow and not stress"],
                base_env=base_env,
                extra_env={"HYPOTHESIS_PROFILE": "fast"},
            ),
            _cmd_step(
                "Type stub parity (mypy.stubtest)",
                [python_exe, "-m", "mypy.stubtest", "fast_multiprocessing._rust"],
                base_env=base_env,
            ),
            _cmd_step(
                "Strict package type check (mypy)",
                [python_exe, "-m", "mypy"],
                base_env=base_env,
            ),
        ]

    hypothesis_profile = "ci" if tier == "pr" else "deep"
    rust_test_cmd = (
        ["cargo", "+stable", "test", "--locked"]
        if tier == "pr"
        else ["cargo", "+stable", "test", "--locked", "--", "--include-ignored"]
    )
    rust_test_label = (
        "Rust unit tests"
        if tier == "pr"
        else "Rust unit tests (including ignored)"
    )

    steps = [
        _cmd_step(
            "Rust format check",
            ["cargo", "+stable", "fmt", "--check"],
            base_env=base_env,
        ),
        _cmd_step(
            "Rust clippy (default features)",
            ["cargo", "+stable", "clippy", "--locked", "--all-targets", "--", "-D", "warnings"],
            base_env=base_env,
        ),
        _cmd_step(
            "Rust clippy (--no-default-features)",
            [
                "cargo",
                "+stable",
                "clippy",
                "--locked",
                "--no-default-features",
                "--all-targets",
                "--",
                "-D",
                "warnings",
            ],
            base_env=base_env,
        ),
        _cmd_step(rust_test_label, rust_test_cmd, base_env=base_env),
        _cmd_step(
            "Miri undefined-behavior tests",
            ["cargo", "+nightly", "miri", "test", "--no-default-features"],
            base_env=base_env,
        ),
        _cmd_step(
            "Loom concurrency model tests",
            ["cargo", "+stable", "test", "--locked", "--no-default-features", "--release", "loom"],
            base_env=base_env,
            extra_env={"RUSTFLAGS": "--cfg loom"},
        ),
        _cmd_step(
            f"Python full pytest suite (Hypothesis {hypothesis_profile} profile)",
            [python_exe, "-m", "pytest", "-v"],
            base_env=base_env,
            extra_env={"HYPOTHESIS_PROFILE": hypothesis_profile},
        ),
        _cmd_step(
            "Type stub parity (mypy.stubtest)",
            [python_exe, "-m", "mypy.stubtest", "fast_multiprocessing._rust"],
            base_env=base_env,
        ),
        _cmd_step(
            "Strict package type check (mypy)",
            [python_exe, "-m", "mypy"],
            base_env=base_env,
        ),
        _packaging_step(python_exe, base_env, keep_dist=keep_dist),
    ]

    if tier == "deep":
        steps.append(_mutants_step(base_env))

    return steps


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the verification runner."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--tier",
        choices=("fast", "pr", "deep"),
        default="fast",
        help="verification depth to run (default: fast)",
    )
    parser.add_argument(
        "--keep-dist",
        action="store_true",
        help="preserve the temporary wheel/sdist build directory on pr/deep tiers",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Execute verification steps sequentially and stop on first failure."""
    args = parse_args(argv)
    python_exe = os.environ.get("PYTHON") or sys.executable
    steps = build_steps(args.tier, python_exe=python_exe, keep_dist=args.keep_dist)
    total = len(steps)

    print(f"Running verification tier={args.tier!r} using PYTHON={python_exe}", flush=True)
    for index, step in enumerate(steps, 1):
        print(f"\n[STEP {index}/{total}] {step.name}", flush=True)
        returncode = step.action()
        if returncode != 0:
            print(
                f"\n[FAIL] Step {index}/{total} ({step.name}) exited with code {returncode}",
                file=sys.stderr,
                flush=True,
            )
            return returncode

    print(f"\n[OK] All {total} verification steps passed for tier={args.tier!r}.", flush=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("\n[ABORTED] Interrupted by user.", file=sys.stderr, flush=True)
        raise SystemExit(130)
