# Releasing

The release target is CPython 3.11-3.14 on macOS 11+ on Apple Silicon.
`Cargo.toml` is the version source for both Rust and Python. Version 0.1.0 is
an alpha queue-core release and should be published as a GitHub prerelease.

## Before tagging

1. Set the version in `Cargo.toml`, update `Cargo.lock` with `cargo check`, and
   update `CHANGELOG.md`.
2. Run `python scripts/check_release.py`, `cargo fmt --check`, and
   `cargo test --locked -- --nocapture`.
3. Build and test optimized wheels for every supported Python version. The CI
   workflow does this on macOS arm64, runs the full Python suite and examples
   against each installed wheel, and rebuilds and tests the source archive.
4. Commit the release changes to the repository's default branch and wait for
   CI to pass. The primary local checkout currently uses `master`.

To run the wheel checks locally for an available interpreter:

```bash
python -m pip install 'maturin>=1.8,<2' twine
python -m maturin build --release --locked --out dist --interpreter python
python -m pip install --force-reinstall --no-deps --no-index --find-links dist fast-multiprocessing
python -m unittest discover -s tests -p 'test*.py' -v
python examples/spawn_queue.py
python examples/fixed_spsc_batch.py
python -m maturin sdist --out dist
python -m twine check dist/*
```

Use an empty output directory when rebuilding a release. After collecting all
four wheels and the source archive, validate their versions, metadata, type
files, license, source contents, and asset names:

```bash
python scripts/check_release.py --tag v0.1.0 --dist-dir dist
```

## Prepare the GitHub draft

Configure the intended GitHub repository as `origin` and push the default
branch before pushing a release tag. For version 0.1.0:

```bash
git tag -a v0.1.0 -m 'fast-multiprocessing 0.1.0'
git push origin master
git push origin v0.1.0
```

The tag triggers **Prepare GitHub release**. It requires the tag to match
`Cargo.toml`, reruns CI, and creates a **draft prerelease** containing:

- four native macOS arm64 wheels, one per supported CPython version;
- the buildable `.tar.gz` source distribution;
- `SHA256SUMS` for all five distribution files;
- release notes from `CHANGELOG.md`.

Review the draft and publish it in GitHub when ready. The workflow does not
publish to PyPI. It needs only the repository's built-in `GITHUB_TOKEN` with
write access to release contents; no custom publishing secret is required.

For a failed run, use **Re-run failed jobs**, or run the release workflow
manually with the existing release tag selected. A complete rerun will not
overwrite an existing release: delete an unwanted draft before recreating it.
Do not move a tag or replace assets after publication; release a new version.

On a Mac where Xcode's first-run setup blocks command-line builds but the
standalone Command Line Tools are installed, set
`DEVELOPER_DIR=/Library/Developer/CommandLineTools` for the build command.

The release profile disables symbol stripping to avoid the
[Rust/LLVM LINKEDIT alignment bug](https://github.com/rust-lang/rust/issues/157750)
on newer macOS loaders. The release checker also verifies the alignment inside
every wheel, even when CI runs on an older macOS version.

## Local preparation: November 10, 2026

Validated on macOS 27.2 arm64 with Rust 1.97.1 and Maturin 1.16.0:

- 96 Rust tests in both debug and optimized release profiles; formatting passed.
- 389 Python tests and both examples in each clean wheel environment: CPython
  3.11.14, 3.12.7, 3.13.13, and 3.14.4.
- A clean source-archive build, followed by its 389 shipped tests and examples.
- All five archives passed Twine metadata checks and the release asset checker,
  including native extension alignment, license, and typing files.
- Both GitHub workflows passed Actionlint 1.7.12.

GitHub-hosted execution remains to be checked after connecting and pushing the
repository. The local repository had no remote configured during preparation.
The macOS 11 deployment target is encoded in the wheels; these local checks did
not run on macOS 11.
