# Releasing

Release wheels target CPython 3.11-3.14 on:

- **Linux `x86_64`** (`manylinux_2_28`, ELF64 `EM_X86_64`)
- **macOS 11+ Apple Silicon** (`macosx_11_0_arm64`, Mach-O `arm64`)

`Cargo.toml` is the single source of truth for both Rust and Python package
versions.

## Before Tagging

1. Update `version` in `Cargo.toml`, refresh `Cargo.lock` via `cargo check`, and
   update `CHANGELOG.md`.
2. Run local lint, test, and metadata checks:

```bash
cargo fmt --check
cargo clippy --locked -- -D warnings
cargo test --locked -- --nocapture
python scripts/check_release.py
```

3. Build and verify a local release wheel + sdist in a clean directory:

```bash
python -m pip install 'maturin>=1.8,<2' twine
python -m maturin build --release --locked --out dist --interpreter python
python -m maturin sdist --out dist
python -m twine check dist/*
python scripts/check_release.py --tag v0.1.0 --dist-dir dist --platform single-wheel
```

4. Commit to `master` and verify CI passes across both `ubuntu-24.04` (`x86_64`)
   and `macos-15` (`arm64`) matrices.

## Publishing a Draft GitHub Release

Tag and push:

```bash
git tag -a v0.1.0 -m 'fast-multiprocessing 0.1.0'
git push origin master
git push origin v0.1.0
```

`.github/workflows/release.yml` validates the tag against `Cargo.toml`, runs
`.github/workflows/ci.yml` to build and test all 8 wheels (4 Linux `x86_64`
`manylinux_2_28` wheels + 4 macOS `arm64` wheels) and the `.tar.gz` sdist,
verifies every archive with `scripts/check_release.py --tag "$RELEASE_TAG"
--dist-dir dist`, generates `SHA256SUMS`, and creates a draft GitHub prerelease.

Note: `Cargo.toml` keeps `strip = "none"` in `[profile.release]` to avoid the
[Rust/LLVM macOS LINKEDIT alignment bug](https://github.com/rust-lang/rust/issues/157750);
`scripts/check_release.py` verifies both ELF64 `EM_X86_64` headers on Linux
wheels and Mach-O `LC_SYMTAB` alignment on macOS wheels.
