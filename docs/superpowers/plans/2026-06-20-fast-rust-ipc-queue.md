# Fast Rust IPC Queue Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the first benchmarked Rust-backed Python queue that moves raw `bytes` between local Python processes faster than standard Python/Torch queues on at least one realistic workload.

**Architecture:** The package is a mixed Rust/Python project built by `maturin`. Python exposes `fast_multiprocessing.Queue`; Rust owns the hot path, using POSIX shared memory on macOS, a bounded MPMC ring buffer with per-slot sequence numbers, and PyO3 bindings that release the GIL around blocking operations. Benchmarks compare the new queue against `multiprocessing.Queue`, `multiprocessing.SimpleQueue`, and `torch.multiprocessing.Queue` when Torch is installed.

**Tech Stack:** Python 3.14, Rust nightly 1.93, PyO3, maturin, POSIX `shm_open`/`mmap` via `libc`, `unittest`, `multiprocessing`, `time.perf_counter_ns`.

---

## Source References

- Design spec: `docs/superpowers/specs/2026-06-20-fast-rust-ipc-queue-design.md`
- Maturin mixed Rust/Python layout: `https://www.maturin.rs/project_layout`
- PyO3 module and class APIs: `https://pyo3.rs/main/module`, `https://pyo3.rs/main/class`

## File Structure

- Create `pyproject.toml`: Python project metadata, maturin build backend, module name.
- Create `Cargo.toml`: Rust crate metadata and dependencies.
- Create `python/fast_multiprocessing/__init__.py`: public package exports.
- Create `python/fast_multiprocessing/py.typed`: typing marker.
- Create `src/lib.rs`: PyO3 module registration and `Queue` class export.
- Create `src/error.rs`: Rust-to-Python exception helpers for `queue.Empty`, `queue.Full`, `ValueError`, and `RuntimeError`.
- Create `src/shared_memory.rs`: POSIX shared-memory creation, opening, mapping, unmapping, and unlinking.
- Create `src/layout.rs`: shared-memory header, slot metadata, offset calculation, and initialization.
- Create `src/ring.rs`: bounded MPMC ring-buffer operations over shared memory.
- Create `src/queue.rs`: PyO3 `Queue` class, Python method signatures, blocking loops, pickling descriptor.
- Create `tests/test_import.py`: import and package-shape tests.
- Create `tests/test_queue_basic.py`: single-process API tests.
- Create `tests/test_queue_process.py`: spawned-process sharing tests.
- Create `tests/test_queue_stress.py`: MPSC/MPMC correctness stress tests.
- Create `benchmarks/bench_queues.py`: benchmark harness and JSON/table output.
- Create `tests/test_benchmark_harness.py`: tiny benchmark verification.
- Create `README.md`: build, test, and benchmark commands.

## Task 1: Scaffold an Importable Rust/Python Package

**Files:**
- Create: `tests/test_import.py`
- Create: `pyproject.toml`
- Create: `Cargo.toml`
- Create: `python/fast_multiprocessing/__init__.py`
- Create: `python/fast_multiprocessing/py.typed`
- Create: `src/lib.rs`
- Create: `README.md`

- [ ] **Step 1: Write the failing import test**

Create `tests/test_import.py`:

```python
import unittest


class PackageImportTests(unittest.TestCase):
    def test_queue_is_exported_from_package_root(self) -> None:
        from fast_multiprocessing import Queue

        queue = Queue(capacity=2, slot_size=16)
        self.assertEqual(queue.capacity, 2)
        self.assertEqual(queue.slot_size, 16)
        queue.close()


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 2: Run the test to verify it fails**

Run:

```bash
python3 -m unittest tests.test_import -v
```

Expected: FAIL with `ModuleNotFoundError: No module named 'fast_multiprocessing'`.

- [ ] **Step 3: Add the minimal project scaffold**

Create `pyproject.toml`:

```toml
[build-system]
requires = ["maturin>=1.8,<2"]
build-backend = "maturin"

[project]
name = "fast-multiprocessing"
version = "0.1.0"
description = "Rust-backed multiprocessing primitives for low-latency local IPC"
requires-python = ">=3.11"
readme = "README.md"
license = { text = "MIT" }
authors = [{ name = "fast-multiprocessing contributors" }]
classifiers = [
  "Programming Language :: Python :: 3",
  "Programming Language :: Rust",
  "Operating System :: MacOS",
]

[tool.maturin]
python-source = "python"
module-name = "fast_multiprocessing._rust"
features = ["pyo3/extension-module"]
```

Create `Cargo.toml`:

```toml
[package]
name = "fast-multiprocessing"
version = "0.1.0"
edition = "2021"
publish = false

[lib]
name = "fast_multiprocessing"
crate-type = ["cdylib"]

[dependencies]
libc = "0.2"
pyo3 = { version = "0.27", features = ["extension-module"] }
```

Create `python/fast_multiprocessing/__init__.py`:

```python
"""Rust-backed multiprocessing primitives."""

from ._rust import Queue

__all__ = ["Queue"]
```

Create the empty marker file `python/fast_multiprocessing/py.typed`.

Create `src/lib.rs`:

```rust
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct Queue {
    capacity: usize,
    slot_size: usize,
    closed: AtomicBool,
}

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096))]
    fn new(capacity: usize, slot_size: usize) -> PyResult<Self> {
        if capacity == 0 {
            return Err(PyValueError::new_err("capacity must be greater than 0"));
        }
        if slot_size == 0 {
            return Err(PyValueError::new_err("slot_size must be greater than 0"));
        }
        Ok(Self {
            capacity,
            slot_size,
            closed: AtomicBool::new(false),
        })
    }

    #[getter]
    fn capacity(&self) -> usize {
        self.capacity
    }

    #[getter]
    fn slot_size(&self) -> usize {
        self.slot_size
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

#[pymodule]
#[pyo3(name = "_rust")]
mod rust_module {
    #[pymodule_export]
    use super::Queue;
}
```

Create `README.md`:

```markdown
# fast-multiprocessing

Rust-backed multiprocessing primitives for local Python processes.

## Development

Install the editable package:

```bash
python3 -m pip install -e .
```

Run tests:

```bash
python3 -m unittest discover -v
```
```

- [ ] **Step 4: Install and run the test to verify it passes**

Run:

```bash
python3 -m pip install -e .
python3 -m unittest tests.test_import -v
```

Expected: PASS. If dependency download is blocked by the sandbox, rerun the install command with escalation.

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml Cargo.toml python/fast_multiprocessing/__init__.py python/fast_multiprocessing/py.typed src/lib.rs README.md tests/test_import.py
git commit -m "chore: scaffold rust python package"
```

## Task 2: Define the Queue API Contract in Python Tests

**Files:**
- Create: `tests/test_queue_basic.py`
- Modify: `src/lib.rs`
- Create: `src/error.rs`
- Create: `src/queue.rs`

- [ ] **Step 1: Write failing single-process queue tests**

Create `tests/test_queue_basic.py`:

```python
import queue as std_queue
import unittest

from fast_multiprocessing import Queue


class QueueBasicTests(unittest.TestCase):
    def test_put_get_bytes_round_trips(self) -> None:
        q = Queue(capacity=4, slot_size=32)
        q.put(b"abc")
        self.assertEqual(q.get(), b"abc")
        q.close()

    def test_rejects_payload_larger_than_slot_size(self) -> None:
        q = Queue(capacity=2, slot_size=3)
        with self.assertRaisesRegex(ValueError, "payload length 4 exceeds slot_size 3"):
            q.put(b"abcd")
        q.close()

    def test_nonblocking_get_from_empty_queue_raises_empty(self) -> None:
        q = Queue(capacity=2, slot_size=16)
        with self.assertRaises(std_queue.Empty):
            q.get(block=False)
        q.close()

    def test_nonblocking_put_to_full_queue_raises_full(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        q.put(b"one")
        with self.assertRaises(std_queue.Full):
            q.put(b"two", block=False)
        q.close()

    def test_close_prevents_operations(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        q.close()
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.put(b"x")
        with self.assertRaisesRegex(RuntimeError, "queue is closed"):
            q.get(block=False)

    def test_size_state_helpers_reflect_ring_state(self) -> None:
        q = Queue(capacity=2, slot_size=16)
        self.assertTrue(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 0)
        q.put(b"a")
        self.assertFalse(q.empty())
        self.assertFalse(q.full())
        self.assertEqual(q.qsize(), 1)
        q.put(b"b")
        self.assertTrue(q.full())
        self.assertEqual(q.qsize(), 2)
        self.assertEqual(q.get(), b"a")
        self.assertEqual(q.get(), b"b")
        self.assertTrue(q.empty())
        q.close()


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 2: Run tests to verify the new tests fail**

Run:

```bash
python3 -m unittest tests.test_queue_basic -v
```

Expected: FAIL with `AttributeError` for missing `put`, `get`, `qsize`, `empty`, or `full`.

- [ ] **Step 3: Move the PyO3 class to `src/queue.rs` and add temporary in-process storage**

Create `src/error.rs`:

```rust
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyType;

pub fn value_error(message: impl Into<String>) -> PyErr {
    PyValueError::new_err(message.into())
}

pub fn runtime_error(message: impl Into<String>) -> PyErr {
    PyRuntimeError::new_err(message.into())
}

pub fn queue_empty(py: Python<'_>) -> PyErr {
    queue_exception(py, "Empty", "queue is empty")
}

pub fn queue_full(py: Python<'_>) -> PyErr {
    queue_exception(py, "Full", "queue is full")
}

fn queue_exception(py: Python<'_>, name: &str, message: &str) -> PyErr {
    match py
        .import("queue")
        .and_then(|module| module.getattr(name))
        .and_then(|obj| obj.cast_into::<PyType>())
    {
        Ok(exc_type) => PyErr::from_type(exc_type, message),
        Err(_) => PyRuntimeError::new_err(message.to_string()),
    }
}
```

Create `src/queue.rs`:

```rust
use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use pyo3::prelude::*;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct Queue {
    capacity: usize,
    slot_size: usize,
    closed: AtomicBool,
    items: Mutex<VecDeque<Vec<u8>>>,
}

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096))]
    pub fn new(capacity: usize, slot_size: usize) -> PyResult<Self> {
        if capacity == 0 {
            return Err(value_error("capacity must be greater than 0"));
        }
        if slot_size == 0 {
            return Err(value_error("slot_size must be greater than 0"));
        }
        Ok(Self {
            capacity,
            slot_size,
            closed: AtomicBool::new(false),
            items: Mutex::new(VecDeque::with_capacity(capacity)),
        })
    }

    #[getter]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[getter]
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put(&self, py: Python<'_>, data: &[u8], block: bool, timeout: Option<f64>) -> PyResult<()> {
        self.ensure_open()?;
        if data.len() > self.slot_size {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                data.len(),
                self.slot_size
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let mut items = self.items.lock().map_err(|_| runtime_error("queue lock poisoned"))?;
        if items.len() == self.capacity {
            return Err(queue_full(py));
        }
        items.push_back(data.to_vec());
        Ok(())
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn get(&self, py: Python<'_>, block: bool, timeout: Option<f64>) -> PyResult<Vec<u8>> {
        self.ensure_open()?;
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let mut items = self.items.lock().map_err(|_| runtime_error("queue lock poisoned"))?;
        match items.pop_front() {
            Some(data) => Ok(data),
            None => Err(queue_empty(py)),
        }
    }

    pub fn qsize(&self) -> PyResult<usize> {
        self.ensure_open()?;
        let items = self.items.lock().map_err(|_| runtime_error("queue lock poisoned"))?;
        Ok(items.len())
    }

    pub fn empty(&self) -> PyResult<bool> {
        Ok(self.qsize()? == 0)
    }

    pub fn full(&self) -> PyResult<bool> {
        Ok(self.qsize()? == self.capacity)
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

impl Queue {
    fn ensure_open(&self) -> PyResult<()> {
        if self.closed.load(Ordering::Acquire) {
            Err(runtime_error("queue is closed"))
        } else {
            Ok(())
        }
    }
}
```

Replace `src/lib.rs`:

```rust
mod error;
mod queue;

#[pymodule]
#[pyo3(name = "_rust")]
mod rust_module {
    #[pymodule_export]
    use crate::queue::Queue;
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run:

```bash
python3 -m unittest tests.test_import tests.test_queue_basic -v
```

Expected: PASS. This establishes the Python API contract before replacing the temporary storage with shared memory.

- [ ] **Step 5: Commit**

```bash
git add src/lib.rs src/error.rs src/queue.rs tests/test_queue_basic.py
git commit -m "test: define queue api contract"
```

## Task 3: Implement POSIX Shared Memory Mapping

**Files:**
- Create: `src/shared_memory.rs`
- Modify: `src/lib.rs`

- [ ] **Step 1: Write Rust unit tests for shared memory creation and reopen**

Create `src/shared_memory.rs` with only the tests first:

```rust
#[cfg(test)]
mod tests {
    use super::SharedMemory;

    #[test]
    fn create_map_write_and_reopen_shared_memory() {
        let region = SharedMemory::create(4096).expect("create shared memory");
        let name = region.name().to_string();
        unsafe {
            region.as_mut_slice()[0..4].copy_from_slice(b"fast");
        }

        let reopened = SharedMemory::open(&name, 4096).expect("open shared memory");
        unsafe {
            assert_eq!(&reopened.as_slice()[0..4], b"fast");
        }
    }

    #[test]
    fn rejects_zero_length_region() {
        let err = SharedMemory::create(0).expect_err("zero-length region must fail");
        assert!(err.contains("length must be greater than 0"));
    }
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run:

```bash
cargo test shared_memory -- --nocapture
```

Expected: FAIL with unresolved import or missing `SharedMemory`.

- [ ] **Step 3: Implement macOS POSIX shared memory**

Replace `src/shared_memory.rs` with:

```rust
use libc::{c_void, close, ftruncate, mmap, munmap, off_t, shm_open, shm_unlink, MAP_FAILED, MAP_SHARED, O_CREAT, O_EXCL, O_RDWR, PROT_READ, PROT_WRITE};
use std::ffi::CString;
use std::io;
use std::num::NonZeroUsize;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static NAME_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
pub struct SharedMemory {
    name: CString,
    ptr: NonNull<u8>,
    len: NonZeroUsize,
    owner: bool,
}

unsafe impl Send for SharedMemory {}
unsafe impl Sync for SharedMemory {}

impl SharedMemory {
    pub fn create(len: usize) -> Result<Self, String> {
        let len = NonZeroUsize::new(len).ok_or_else(|| "length must be greater than 0".to_string())?;
        let name = unique_name()?;
        let fd = unsafe { shm_open(name.as_ptr(), O_CREAT | O_EXCL | O_RDWR, 0o600) };
        if fd < 0 {
            return Err(format!("shm_open create failed: {}", io::Error::last_os_error()));
        }
        let truncate_result = unsafe { ftruncate(fd, len.get() as off_t) };
        if truncate_result != 0 {
            let err = io::Error::last_os_error();
            unsafe {
                close(fd);
                shm_unlink(name.as_ptr());
            }
            return Err(format!("ftruncate failed: {err}"));
        }
        let mapped = map_fd(fd, len.get());
        unsafe {
            close(fd);
        }
        match mapped {
            Ok(ptr) => Ok(Self { name, ptr, len, owner: true }),
            Err(err) => {
                unsafe {
                    shm_unlink(name.as_ptr());
                }
                Err(err)
            }
        }
    }

    pub fn open(name: &str, len: usize) -> Result<Self, String> {
        let len = NonZeroUsize::new(len).ok_or_else(|| "length must be greater than 0".to_string())?;
        let name = CString::new(name).map_err(|_| "shared memory name contains nul byte".to_string())?;
        let fd = unsafe { shm_open(name.as_ptr(), O_RDWR, 0o600) };
        if fd < 0 {
            return Err(format!("shm_open open failed: {}", io::Error::last_os_error()));
        }
        let mapped = map_fd(fd, len.get());
        unsafe {
            close(fd);
        }
        mapped.map(|ptr| Self { name, ptr, len, owner: false })
    }

    pub fn name(&self) -> &str {
        self.name.to_str().expect("generated shared memory name is valid utf-8")
    }

    pub fn len(&self) -> usize {
        self.len.get()
    }

    pub unsafe fn as_slice(&self) -> &[u8] {
        std::slice::from_raw_parts(self.ptr.as_ptr(), self.len.get())
    }

    pub unsafe fn as_mut_slice(&self) -> &mut [u8] {
        std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len.get())
    }
}

impl Drop for SharedMemory {
    fn drop(&mut self) {
        unsafe {
            let _ = munmap(self.ptr.as_ptr() as *mut c_void, self.len.get());
            if self.owner {
                let _ = shm_unlink(self.name.as_ptr());
            }
        }
    }
}

fn map_fd(fd: i32, len: usize) -> Result<NonNull<u8>, String> {
    let ptr = unsafe {
        mmap(
            std::ptr::null_mut(),
            len,
            PROT_READ | PROT_WRITE,
            MAP_SHARED,
            fd,
            0,
        )
    };
    if ptr == MAP_FAILED {
        Err(format!("mmap failed: {}", io::Error::last_os_error()))
    } else {
        NonNull::new(ptr as *mut u8).ok_or_else(|| "mmap returned null".to_string())
    }
}

fn unique_name() -> Result<CString, String> {
    let pid = std::process::id();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| format!("system time before unix epoch: {err}"))?
        .as_nanos();
    let counter = NAME_COUNTER.fetch_add(1, Ordering::Relaxed);
    CString::new(format!("/fast_mp_{pid}_{nanos}_{counter}"))
        .map_err(|_| "generated shared memory name contains nul byte".to_string())
}
```

Modify `src/lib.rs`:

```rust
mod error;
mod queue;
mod shared_memory;

#[pymodule]
#[pyo3(name = "_rust")]
mod rust_module {
    #[pymodule_export]
    use crate::queue::Queue;
}
```

- [ ] **Step 4: Run Rust and Python tests**

Run:

```bash
cargo test shared_memory -- --nocapture
python3 -m unittest tests.test_import tests.test_queue_basic -v
```

Expected: both commands PASS.

- [ ] **Step 5: Commit**

```bash
git add src/shared_memory.rs src/lib.rs
git commit -m "feat: add posix shared memory mapping"
```

## Task 4: Add Shared Ring Layout and Single-Process Ring Operations

**Files:**
- Create: `src/layout.rs`
- Create: `src/ring.rs`
- Modify: `src/lib.rs`
- Modify: `src/queue.rs`
- Test: `tests/test_queue_basic.py`

- [ ] **Step 1: Add a failing wraparound regression test**

Append this test to `QueueBasicTests` in `tests/test_queue_basic.py`:

```python
    def test_ring_wraparound_preserves_fifo_order(self) -> None:
        q = Queue(capacity=2, slot_size=16)
        q.put(b"a")
        q.put(b"b")
        self.assertEqual(q.get(), b"a")
        q.put(b"c")
        self.assertEqual(q.get(), b"b")
        self.assertEqual(q.get(), b"c")
        q.close()
```

- [ ] **Step 2: Run the test to verify it still passes with temporary storage**

Run:

```bash
python3 -m unittest tests.test_queue_basic.QueueBasicTests.test_ring_wraparound_preserves_fifo_order -v
```

Expected: PASS. This is a characterization test before replacing storage.

- [ ] **Step 3: Replace temporary storage with shared-memory ring primitives**

Create `src/layout.rs`:

```rust
use std::mem::{align_of, size_of};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, Ordering};

pub const MAGIC: u64 = 0x4641_5354_4d50_5131;
pub const VERSION: u32 = 1;
pub const CACHE_LINE: usize = 64;

#[repr(C, align(64))]
pub struct Header {
    pub magic: u64,
    pub version: u32,
    pub capacity: u32,
    pub slot_size: u32,
    pub flags: u32,
    pub enqueue_pos: PaddedAtomicU64,
    pub dequeue_pos: PaddedAtomicU64,
    pub closed: AtomicU8,
    pub reserved: [u8; 63],
}

#[repr(C, align(64))]
pub struct PaddedAtomicU64 {
    pub value: AtomicU64,
    pub pad: [u8; 56],
}

#[repr(C, align(64))]
pub struct SlotMeta {
    pub sequence: AtomicU64,
    pub len: AtomicU32,
    pub reserved: [u8; 52],
}

pub struct Layout {
    pub capacity: usize,
    pub slot_size: usize,
    pub header_offset: usize,
    pub slots_offset: usize,
    pub payload_offset: usize,
    pub total_len: usize,
}

impl Layout {
    pub fn new(capacity: usize, slot_size: usize) -> Result<Self, String> {
        if capacity == 0 {
            return Err("capacity must be greater than 0".to_string());
        }
        if capacity > u32::MAX as usize {
            return Err("capacity must fit in u32".to_string());
        }
        if slot_size == 0 {
            return Err("slot_size must be greater than 0".to_string());
        }
        if slot_size > u32::MAX as usize {
            return Err("slot_size must fit in u32".to_string());
        }
        let header_offset = 0;
        let slots_offset = align_up(size_of::<Header>(), align_of::<SlotMeta>());
        let slots_len = checked_mul(capacity, size_of::<SlotMeta>())?;
        let payload_offset = align_up(slots_offset + slots_len, CACHE_LINE);
        let payload_len = checked_mul(capacity, slot_size)?;
        let total_len = payload_offset
            .checked_add(payload_len)
            .ok_or_else(|| "shared memory size overflow".to_string())?;
        Ok(Self { capacity, slot_size, header_offset, slots_offset, payload_offset, total_len })
    }
}

pub unsafe fn initialize_region(base: *mut u8, layout: &Layout) {
    let header = base.add(layout.header_offset) as *mut Header;
    header.write(Header {
        magic: MAGIC,
        version: VERSION,
        capacity: layout.capacity as u32,
        slot_size: layout.slot_size as u32,
        flags: 0,
        enqueue_pos: PaddedAtomicU64 { value: AtomicU64::new(0), pad: [0; 56] },
        dequeue_pos: PaddedAtomicU64 { value: AtomicU64::new(0), pad: [0; 56] },
        closed: AtomicU8::new(0),
        reserved: [0; 63],
    });
    for index in 0..layout.capacity {
        let slot = slot_meta_ptr(base, layout, index);
        slot.write(SlotMeta {
            sequence: AtomicU64::new(index as u64),
            len: AtomicU32::new(0),
            reserved: [0; 52],
        });
    }
}

pub unsafe fn header_ptr(base: *mut u8, layout: &Layout) -> *mut Header {
    base.add(layout.header_offset) as *mut Header
}

pub unsafe fn slot_meta_ptr(base: *mut u8, layout: &Layout, index: usize) -> *mut SlotMeta {
    base.add(layout.slots_offset + index * size_of::<SlotMeta>()) as *mut SlotMeta
}

pub unsafe fn payload_ptr(base: *mut u8, layout: &Layout, index: usize) -> *mut u8 {
    base.add(layout.payload_offset + index * layout.slot_size)
}

pub fn validate_header(header: &Header, layout: &Layout) -> Result<(), String> {
    if header.magic != MAGIC {
        return Err("shared memory magic mismatch".to_string());
    }
    if header.version != VERSION {
        return Err("shared memory version mismatch".to_string());
    }
    if header.capacity as usize != layout.capacity {
        return Err("shared memory capacity mismatch".to_string());
    }
    if header.slot_size as usize != layout.slot_size {
        return Err("shared memory slot_size mismatch".to_string());
    }
    Ok(())
}

fn align_up(value: usize, align: usize) -> usize {
    (value + align - 1) & !(align - 1)
}

fn checked_mul(left: usize, right: usize) -> Result<usize, String> {
    left.checked_mul(right).ok_or_else(|| "shared memory size overflow".to_string())
}

#[cfg(test)]
mod tests {
    use super::Layout;

    #[test]
    fn layout_computes_total_length() {
        let layout = Layout::new(4, 128).expect("layout");
        assert!(layout.total_len >= 512);
        assert_eq!(layout.capacity, 4);
        assert_eq!(layout.slot_size, 128);
    }
}
```

Create `src/ring.rs`:

```rust
use crate::layout::{header_ptr, payload_ptr, slot_meta_ptr, validate_header, Header, Layout};
use crate::shared_memory::SharedMemory;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

pub enum TryPut {
    Stored,
    Full,
    Closed,
}

pub enum TryGet {
    Loaded(Vec<u8>),
    Empty,
    Closed,
}

pub struct SharedRing {
    memory: SharedMemory,
    layout: Layout,
}

unsafe impl Send for SharedRing {}
unsafe impl Sync for SharedRing {}

impl SharedRing {
    pub fn create(capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = Layout::new(capacity, slot_size)?;
        let memory = SharedMemory::create(layout.total_len)?;
        unsafe {
            crate::layout::initialize_region(memory.as_mut_slice().as_mut_ptr(), &layout);
        }
        Ok(Self { memory, layout })
    }

    pub fn open(name: &str, capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = Layout::new(capacity, slot_size)?;
        let memory = SharedMemory::open(name, layout.total_len)?;
        unsafe {
            validate_header(&*header_ptr(memory.as_mut_slice().as_mut_ptr(), &layout), &layout)?;
        }
        Ok(Self { memory, layout })
    }

    pub fn descriptor(&self) -> (&str, usize, usize) {
        (self.memory.name(), self.layout.capacity, self.layout.slot_size)
    }

    pub fn capacity(&self) -> usize {
        self.layout.capacity
    }

    pub fn slot_size(&self) -> usize {
        self.layout.slot_size
    }

    pub fn close(&self) {
        unsafe {
            (*self.header()).closed.store(1, Ordering::Release);
        }
    }

    pub fn is_closed(&self) -> bool {
        unsafe { (*self.header()).closed.load(Ordering::Acquire) != 0 }
    }

    pub fn qsize(&self) -> usize {
        unsafe {
            let header = &*self.header();
            let enq = header.enqueue_pos.value.load(Ordering::Acquire);
            let deq = header.dequeue_pos.value.load(Ordering::Acquire);
            enq.saturating_sub(deq).min(self.layout.capacity as u64) as usize
        }
    }

    pub fn try_put(&self, data: &[u8]) -> TryPut {
        if self.is_closed() {
            return TryPut::Closed;
        }
        let capacity = self.layout.capacity as u64;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                let index = (pos % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - pos as i64;
                if diff == 0 {
                    if header
                        .enqueue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        let payload = payload_ptr(self.base(), &self.layout, index);
                        std::ptr::copy_nonoverlapping(data.as_ptr(), payload, data.len());
                        slot.len.store(data.len() as u32, Ordering::Relaxed);
                        slot.sequence.store(pos + 1, Ordering::Release);
                        return TryPut::Stored;
                    }
                } else if diff < 0 {
                    return TryPut::Full;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    pub fn try_get(&self) -> TryGet {
        if self.is_closed() {
            return TryGet::Closed;
        }
        let capacity = self.layout.capacity as u64;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = (pos % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - (pos + 1) as i64;
                if diff == 0 {
                    if header
                        .dequeue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        let len = slot.len.load(Ordering::Relaxed) as usize;
                        let payload = payload_ptr(self.base(), &self.layout, index);
                        let mut out = vec![0_u8; len];
                        std::ptr::copy_nonoverlapping(payload, out.as_mut_ptr(), len);
                        slot.sequence.store(pos + capacity, Ordering::Release);
                        return TryGet::Loaded(out);
                    }
                } else if diff < 0 {
                    return TryGet::Empty;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base(), &self.layout) }
    }

    fn base(&self) -> *mut u8 {
        unsafe { self.memory.as_mut_slice().as_mut_ptr() }
    }
}

pub fn wait_once(iteration: u32) {
    if iteration < 64 {
        std::hint::spin_loop();
    } else if iteration < 128 {
        thread::yield_now();
    } else {
        thread::sleep(Duration::from_micros(50));
    }
}

pub fn deadline(timeout: Option<f64>) -> Option<Instant> {
    timeout.map(|seconds| Instant::now() + Duration::from_secs_f64(seconds.max(0.0)))
}
```

Modify `src/queue.rs` to store `SharedRing` instead of `VecDeque`:

```rust
use crate::error::{queue_empty, queue_full, runtime_error, value_error};
use crate::ring::{deadline, wait_once, SharedRing, TryGet, TryPut};
use pyo3::prelude::*;
use std::sync::Arc;
use std::time::Instant;

#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct Queue {
    ring: Arc<SharedRing>,
}

#[pymethods]
impl Queue {
    #[new]
    #[pyo3(signature = (capacity = 4096, slot_size = 4096))]
    pub fn new(capacity: usize, slot_size: usize) -> PyResult<Self> {
        let ring = SharedRing::create(capacity, slot_size).map_err(runtime_error)?;
        Ok(Self { ring: Arc::new(ring) })
    }

    #[getter]
    pub fn capacity(&self) -> usize {
        self.ring.capacity()
    }

    #[getter]
    pub fn slot_size(&self) -> usize {
        self.ring.slot_size()
    }

    #[pyo3(signature = (data, block = true, timeout = None))]
    pub fn put(&self, py: Python<'_>, data: &[u8], block: bool, timeout: Option<f64>) -> PyResult<()> {
        if data.len() > self.ring.slot_size() {
            return Err(value_error(format!(
                "payload length {} exceeds slot_size {}",
                data.len(),
                self.ring.slot_size()
            )));
        }
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        py.allow_threads(|| self.put_loop(data, block, deadline))
            .map_err(|state| state.into_pyerr(py))
    }

    #[pyo3(signature = (block = true, timeout = None))]
    pub fn get(&self, py: Python<'_>, block: bool, timeout: Option<f64>) -> PyResult<Vec<u8>> {
        if timeout.is_some() && !block {
            return Err(value_error("timeout is invalid when block is false"));
        }
        let deadline = deadline(timeout);
        py.allow_threads(|| self.get_loop(block, deadline))
            .map_err(|state| state.into_pyerr(py))
    }

    pub fn qsize(&self) -> usize {
        self.ring.qsize()
    }

    pub fn empty(&self) -> bool {
        self.ring.qsize() == 0
    }

    pub fn full(&self) -> bool {
        self.ring.qsize() == self.ring.capacity()
    }

    pub fn close(&self) {
        self.ring.close();
    }
}

impl Queue {
    fn put_loop(&self, data: &[u8], block: bool, deadline: Option<Instant>) -> Result<(), QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_put(data) {
                TryPut::Stored => return Ok(()),
                TryPut::Closed => return Err(QueueState::Closed),
                TryPut::Full if !block => return Err(QueueState::Full),
                TryPut::Full => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Full);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }

    fn get_loop(&self, block: bool, deadline: Option<Instant>) -> Result<Vec<u8>, QueueState> {
        let mut iteration = 0;
        loop {
            match self.ring.try_get() {
                TryGet::Loaded(data) => return Ok(data),
                TryGet::Closed => return Err(QueueState::Closed),
                TryGet::Empty if !block => return Err(QueueState::Empty),
                TryGet::Empty => {
                    if deadline.is_some_and(|time| Instant::now() >= time) {
                        return Err(QueueState::Empty);
                    }
                    wait_once(iteration);
                    iteration = iteration.saturating_add(1);
                }
            }
        }
    }
}

enum QueueState {
    Empty,
    Full,
    Closed,
}

impl QueueState {
    fn into_pyerr(self, py: Python<'_>) -> PyErr {
        match self {
            QueueState::Empty => queue_empty(py),
            QueueState::Full => queue_full(py),
            QueueState::Closed => runtime_error("queue is closed"),
        }
    }
}
```

Modify `src/lib.rs`:

```rust
mod error;
mod layout;
mod queue;
mod ring;
mod shared_memory;

#[pymodule]
#[pyo3(name = "_rust")]
mod rust_module {
    #[pymodule_export]
    use crate::queue::Queue;
}
```

- [ ] **Step 4: Run all current tests**

Run:

```bash
cargo test -- --nocapture
python3 -m unittest tests.test_import tests.test_queue_basic -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/layout.rs src/ring.rs src/lib.rs src/queue.rs tests/test_queue_basic.py
git commit -m "feat: back queue with shared memory ring"
```

## Task 5: Verify Blocking and Timeout Behavior

**Files:**
- Modify: `tests/test_queue_basic.py`
- Modify: `src/queue.rs`
- Modify: `src/ring.rs`

- [ ] **Step 1: Add failing timeout behavior tests**

Append these tests to `QueueBasicTests`:

```python
    def test_get_timeout_raises_empty_after_waiting(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        with self.assertRaises(std_queue.Empty):
            q.get(timeout=0.01)
        q.close()

    def test_put_timeout_raises_full_after_waiting(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        q.put(b"x")
        with self.assertRaises(std_queue.Full):
            q.put(b"y", timeout=0.01)
        q.close()

    def test_timeout_with_nonblocking_mode_is_rejected(self) -> None:
        q = Queue(capacity=1, slot_size=16)
        with self.assertRaisesRegex(ValueError, "timeout is invalid when block is false"):
            q.get(block=False, timeout=0.01)
        with self.assertRaisesRegex(ValueError, "timeout is invalid when block is false"):
            q.put(b"x", block=False, timeout=0.01)
        q.close()
```

- [ ] **Step 2: Run timeout tests to verify failures or hangs are visible**

Run:

```bash
python3 -m unittest tests.test_queue_basic.QueueBasicTests.test_get_timeout_raises_empty_after_waiting tests.test_queue_basic.QueueBasicTests.test_put_timeout_raises_full_after_waiting tests.test_queue_basic.QueueBasicTests.test_timeout_with_nonblocking_mode_is_rejected -v
```

Expected: FAIL if timeout paths are incomplete; PASS if Task 4 already implemented the loops exactly.

- [ ] **Step 3: Tighten timeout loops and closed checks**

Edit `src/queue.rs` so `put_loop` and `get_loop` check `Instant::now() >= deadline` after each failed attempt and before each sleep. Edit `src/ring.rs` so `try_put` and `try_get` return `Closed` when the shared header is closed before reading positions.

Use this exact loop condition in both methods:

```rust
if deadline.is_some_and(|time| Instant::now() >= time) {
    return Err(QueueState::Full);
}
```

For `get_loop`, use:

```rust
if deadline.is_some_and(|time| Instant::now() >= time) {
    return Err(QueueState::Empty);
}
```

- [ ] **Step 4: Run timeout and basic tests**

Run:

```bash
python3 -m unittest tests.test_queue_basic -v
```

Expected: PASS in under one second.

- [ ] **Step 5: Commit**

```bash
git add tests/test_queue_basic.py src/queue.rs src/ring.rs
git commit -m "test: cover queue blocking timeout semantics"
```

## Task 6: Make Queue Handles Pickleable Across Spawned Processes

**Files:**
- Create: `tests/test_queue_process.py`
- Modify: `src/queue.rs`

- [ ] **Step 1: Write failing spawned-process tests**

Create `tests/test_queue_process.py`:

```python
import multiprocessing as mp
import unittest

from fast_multiprocessing import Queue


def _child_put(q: Queue, payload: bytes) -> None:
    q.put(payload)


def _child_get(q: Queue, out: mp.Queue) -> None:
    out.put(q.get())


class QueueProcessTests(unittest.TestCase):
    def test_spawned_child_can_put_into_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = Queue(capacity=4, slot_size=32)
        child = ctx.Process(target=_child_put, args=(q, b"from-child"))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(q.get(), b"from-child")
        q.close()

    def test_spawned_child_can_get_from_parent_queue(self) -> None:
        ctx = mp.get_context("spawn")
        q = Queue(capacity=4, slot_size=32)
        result = ctx.Queue()
        q.put(b"from-parent")
        child = ctx.Process(target=_child_get, args=(q, result))
        child.start()
        child.join(5)
        self.assertEqual(child.exitcode, 0)
        self.assertEqual(result.get(timeout=1), b"from-parent")
        q.close()


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 2: Run process tests to verify they fail**

Run:

```bash
python3 -m unittest tests.test_queue_process -v
```

Expected: FAIL with a pickling/reduction error for `Queue`.

- [ ] **Step 3: Add descriptor reconstruction to the Rust class**

Modify `src/ring.rs` to expose a rebuild constructor that opens by name. The methods already exist in Task 4; keep `SharedRing::open(name, capacity, slot_size)`.

Modify `src/queue.rs`:

```rust
use pyo3::types::PyType;
```

Add these methods inside `#[pymethods] impl Queue`:

```rust
    #[classmethod]
    fn _from_descriptor(
        _cls: &Bound<'_, PyType>,
        name: String,
        capacity: usize,
        slot_size: usize,
    ) -> PyResult<Self> {
        let ring = SharedRing::open(&name, capacity, slot_size).map_err(runtime_error)?;
        Ok(Self { ring: Arc::new(ring) })
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, (String, usize, usize))> {
        let module = py.import("fast_multiprocessing._rust")?;
        let queue_type = module.getattr("Queue")?;
        let rebuild = queue_type.getattr("_from_descriptor")?.unbind();
        let (name, capacity, slot_size) = self.ring.descriptor();
        Ok((rebuild, (name.to_string(), capacity, slot_size)))
    }
```

- [ ] **Step 4: Run process and basic tests**

Run:

```bash
python3 -m unittest tests.test_queue_process tests.test_queue_basic -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/queue.rs tests/test_queue_process.py
git commit -m "feat: share queue handles across spawned processes"
```

## Task 7: Add Multi-Producer and Multi-Consumer Correctness Stress Tests

**Files:**
- Create: `tests/test_queue_stress.py`
- Modify: `src/ring.rs`

- [ ] **Step 1: Write failing process stress tests**

Create `tests/test_queue_stress.py`:

```python
import multiprocessing as mp
import queue as std_queue
import unittest

from fast_multiprocessing import Queue


def _producer(q: Queue, producer_id: int, count: int) -> None:
    for index in range(count):
        q.put(f"{producer_id}:{index}".encode("ascii"))


def _consumer(q: Queue, total: int, out: mp.Queue) -> None:
    seen: list[bytes] = []
    for _ in range(total):
        seen.append(q.get(timeout=5.0))
    out.put(seen)


def _consumer_until_empty(q: Queue, out: mp.Queue) -> None:
    seen: list[bytes] = []
    while True:
        try:
            seen.append(q.get(timeout=0.05))
        except std_queue.Empty:
            out.put(seen)
            return


class QueueStressTests(unittest.TestCase):
    def test_many_producers_deliver_every_message_once(self) -> None:
        ctx = mp.get_context("spawn")
        producer_count = 4
        messages_per_producer = 128
        total = producer_count * messages_per_producer
        q = Queue(capacity=16, slot_size=32)
        out = ctx.Queue()
        consumer = ctx.Process(target=_consumer, args=(q, total, out))
        producers = [
            ctx.Process(target=_producer, args=(q, producer_id, messages_per_producer))
            for producer_id in range(producer_count)
        ]
        consumer.start()
        for process in producers:
            process.start()
        for process in producers:
            process.join(10)
            self.assertEqual(process.exitcode, 0)
        consumer.join(10)
        self.assertEqual(consumer.exitcode, 0)
        seen = out.get(timeout=1)
        expected = {
            f"{producer_id}:{index}".encode("ascii")
            for producer_id in range(producer_count)
            for index in range(messages_per_producer)
        }
        self.assertEqual(set(seen), expected)
        self.assertEqual(len(seen), total)
        q.close()

    def test_many_consumers_partition_messages_without_duplicates(self) -> None:
        ctx = mp.get_context("spawn")
        q = Queue(capacity=16, slot_size=32)
        total = 256
        for index in range(total):
            q.put(f"msg:{index}".encode("ascii"))
        out = ctx.Queue()
        consumers = [ctx.Process(target=_consumer_until_empty, args=(q, out)) for _ in range(4)]
        for process in consumers:
            process.start()
        for process in consumers:
            process.join(10)
            self.assertEqual(process.exitcode, 0)
        merged: list[bytes] = []
        for _ in consumers:
            merged.extend(out.get(timeout=1))
        self.assertEqual(len(merged), total)
        self.assertEqual(len(set(merged)), total)
        q.close()


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 2: Run stress tests**

Run:

```bash
python3 -m unittest tests.test_queue_stress -v
```

Expected: PASS only if the MPMC ring is correct. FAIL, timeout, duplicate messages, or missing messages means the ring algorithm needs repair before benchmarking.

- [ ] **Step 3: Repair MPMC sequence handling if stress tests fail**

Use these invariants in `src/ring.rs`:

```rust
// Enqueue owns slot when slot.sequence == enqueue_pos.
// Publish enqueue by storing slot.sequence = enqueue_pos + 1 with Release.
// Dequeue owns slot when slot.sequence == dequeue_pos + 1.
// Release slot by storing slot.sequence = dequeue_pos + capacity with Release.
```

Use `Ordering::Acquire` when loading `slot.sequence`, `Ordering::Release` when publishing `slot.sequence`, and CAS on global positions with `Ordering::Relaxed` because slot sequence publication carries payload visibility.

- [ ] **Step 4: Run all correctness tests**

Run:

```bash
cargo test -- --nocapture
python3 -m unittest discover -v
```

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/ring.rs tests/test_queue_stress.py
git commit -m "test: stress mpmc queue correctness"
```

## Task 8: Add a Benchmark Harness With JSON and Table Output

**Files:**
- Create: `benchmarks/bench_queues.py`
- Create: `tests/test_benchmark_harness.py`
- Modify: `README.md`

- [ ] **Step 1: Write a failing benchmark harness test**

Create `tests/test_benchmark_harness.py`:

```python
import json
import subprocess
import sys
import unittest


class BenchmarkHarnessTests(unittest.TestCase):
    def test_tiny_benchmark_outputs_json_records(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                "benchmarks/bench_queues.py",
                "--messages",
                "8",
                "--payload-size",
                "8",
                "--capacity",
                "4",
                "--topology",
                "spsc",
                "--json-only",
            ],
            check=True,
            text=True,
            capture_output=True,
        )
        records = json.loads(completed.stdout)
        self.assertIsInstance(records, list)
        self.assertTrue(records)
        required = {
            "queue",
            "topology",
            "payload_size",
            "messages",
            "producers",
            "consumers",
            "messages_per_second",
            "mib_per_second",
            "python_version",
            "platform",
            "start_method",
        }
        for record in records:
            self.assertTrue(required.issubset(record))


if __name__ == "__main__":
    unittest.main()
```

- [ ] **Step 2: Run the benchmark harness test to verify it fails**

Run:

```bash
python3 -m unittest tests.test_benchmark_harness -v
```

Expected: FAIL because `benchmarks/bench_queues.py` does not exist.

- [ ] **Step 3: Implement the benchmark command**

Create `benchmarks/bench_queues.py`:

```python
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import platform
import queue as std_queue
import statistics
import sys
import time
from dataclasses import dataclass, asdict
from typing import Callable

from fast_multiprocessing import Queue as FastQueue


def _load_torch_queue():
    try:
        import torch.multiprocessing as torch_mp  # type: ignore
    except Exception:
        return None
    return torch_mp.Queue


@dataclass
class BenchResult:
    queue: str
    topology: str
    payload_size: int
    messages: int
    producers: int
    consumers: int
    capacity: int
    slot_size: int
    seconds: float
    messages_per_second: float
    mib_per_second: float
    python_version: str
    platform: str
    machine: str
    start_method: str
    torch_available: bool


def _producer(q, payload: bytes, count: int) -> None:
    for _ in range(count):
        q.put(payload)


def _consumer(q, count: int) -> None:
    for _ in range(count):
        q.get()


def _bench_queue(
    queue_name: str,
    queue_factory: Callable[[], object],
    topology: str,
    messages: int,
    payload_size: int,
    capacity: int,
    slot_size: int,
) -> BenchResult:
    ctx = mp.get_context("spawn")
    payload = b"x" * payload_size
    if topology == "spsc":
        producers = 1
        consumers = 1
    elif topology == "mpsc":
        producers = 4
        consumers = 1
    elif topology == "mpmc":
        producers = 4
        consumers = 4
    else:
        raise ValueError(f"unknown topology {topology}")

    q = queue_factory()
    per_producer = messages // producers
    produced_total = per_producer * producers
    per_consumer = produced_total // consumers
    consumed_total = per_consumer * consumers
    if consumed_total != produced_total:
        raise ValueError("messages must divide evenly across producers and consumers")

    consumer_processes = [ctx.Process(target=_consumer, args=(q, per_consumer)) for _ in range(consumers)]
    producer_processes = [ctx.Process(target=_producer, args=(q, payload, per_producer)) for _ in range(producers)]

    start = time.perf_counter()
    for process in consumer_processes:
        process.start()
    for process in producer_processes:
        process.start()
    for process in producer_processes:
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"producer exited with {process.exitcode}")
    for process in consumer_processes:
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"consumer exited with {process.exitcode}")
    seconds = time.perf_counter() - start

    close = getattr(q, "close", None)
    if close is not None:
        close()

    mib = (consumed_total * payload_size) / (1024 * 1024)
    return BenchResult(
        queue=queue_name,
        topology=topology,
        payload_size=payload_size,
        messages=consumed_total,
        producers=producers,
        consumers=consumers,
        capacity=capacity,
        slot_size=slot_size,
        seconds=seconds,
        messages_per_second=consumed_total / seconds,
        mib_per_second=mib / seconds,
        python_version=sys.version.split()[0],
        platform=platform.platform(),
        machine=platform.machine(),
        start_method="spawn",
        torch_available=_load_torch_queue() is not None,
    )


def _queue_factories(capacity: int, slot_size: int):
    factories: list[tuple[str, Callable[[], object]]] = [
        ("fast_multiprocessing.Queue", lambda: FastQueue(capacity=capacity, slot_size=slot_size)),
        ("multiprocessing.Queue", lambda: mp.get_context("spawn").Queue(maxsize=capacity)),
        ("multiprocessing.SimpleQueue", lambda: mp.get_context("spawn").SimpleQueue()),
    ]
    torch_queue = _load_torch_queue()
    if torch_queue is not None:
        factories.append(("torch.multiprocessing.Queue", lambda: torch_queue(maxsize=capacity)))
    return factories


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=100_000)
    parser.add_argument("--payload-size", type=int, default=1024)
    parser.add_argument("--capacity", type=int, default=4096)
    parser.add_argument("--slot-size", type=int, default=4096)
    parser.add_argument("--topology", choices=["spsc", "mpsc", "mpmc"], default="spsc")
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    records = [
        asdict(_bench_queue(name, factory, args.topology, args.messages, args.payload_size, args.capacity, args.slot_size))
        for name, factory in _queue_factories(args.capacity, args.slot_size)
    ]

    if args.json_only:
        print(json.dumps(records, indent=2, sort_keys=True))
        return

    print(json.dumps(records, indent=2, sort_keys=True))
    print()
    print(f"{'queue':34} {'msgs/s':>14} {'MiB/s':>12} {'seconds':>10}")
    for record in records:
        print(
            f"{record['queue']:34} "
            f"{record['messages_per_second']:14.0f} "
            f"{record['mib_per_second']:12.2f} "
            f"{record['seconds']:10.4f}"
        )


if __name__ == "__main__":
    main()
```

Remove the unused imports `std_queue` and `statistics` if the linter or interpreter flags them.

Update `README.md`:

```markdown
## Benchmarks

Run a small SPSC benchmark:

```bash
python3 benchmarks/bench_queues.py --messages 100000 --payload-size 1024 --capacity 4096 --slot-size 4096 --topology spsc
```

Run all correctness tests:

```bash
python3 -m unittest discover -v
cargo test -- --nocapture
```
```

- [ ] **Step 4: Run benchmark harness test and one tiny benchmark**

Run:

```bash
python3 -m unittest tests.test_benchmark_harness -v
python3 benchmarks/bench_queues.py --messages 8 --payload-size 8 --capacity 4 --topology spsc --json-only
```

Expected: PASS and JSON records for at least the fast queue and Python queues.

- [ ] **Step 5: Commit**

```bash
git add benchmarks/bench_queues.py tests/test_benchmark_harness.py README.md
git commit -m "feat: add queue benchmark harness"
```

## Task 9: Run Performance Baselines and Record Evidence

**Files:**
- Create: `benchmarks/results/README.md`
- Create: `benchmarks/results/local-baseline.json`
- Modify: `README.md`

- [ ] **Step 1: Create a benchmark evidence directory**

Create `benchmarks/results/README.md`:

```markdown
# Benchmark Results

This directory stores local benchmark outputs used to guide optimization.

Each JSON file records queue name, topology, payload size, message count, process counts, capacity, slot size, Python version, platform, machine architecture, process start method, and whether Torch was available.
```

- [ ] **Step 2: Run the local baseline**

Run:

```bash
python3 benchmarks/bench_queues.py --messages 10000 --payload-size 64 --capacity 1024 --slot-size 1024 --topology spsc --json-only > benchmarks/results/local-baseline.json
```

Expected: command exits 0 and `benchmarks/results/local-baseline.json` contains JSON records.

- [ ] **Step 3: Inspect whether the fast queue beats a baseline**

Run:

```bash
python3 - <<'PY'
import json
from pathlib import Path
records = json.loads(Path("benchmarks/results/local-baseline.json").read_text())
for record in records:
    print(record["queue"], int(record["messages_per_second"]), "msgs/s", round(record["mib_per_second"], 2), "MiB/s")
fast = next(r for r in records if r["queue"] == "fast_multiprocessing.Queue")
others = [r for r in records if r["queue"] != "fast_multiprocessing.Queue"]
best_other = max(others, key=lambda r: r["messages_per_second"])
print("fast_vs_best_other", fast["messages_per_second"] / best_other["messages_per_second"])
PY
```

Expected: printed queue rates and `fast_vs_best_other` ratio. If the ratio is less than or equal to `1.0`, keep the evidence and execute Task 10 before claiming a win.

- [ ] **Step 4: Update README with the evidence command**

Append to `README.md`:

```markdown
## Local Performance Evidence

Generate the local baseline JSON:

```bash
python3 benchmarks/bench_queues.py --messages 10000 --payload-size 64 --capacity 1024 --slot-size 1024 --topology spsc --json-only > benchmarks/results/local-baseline.json
```

Inspect relative throughput:

```bash
python3 - <<'PY'
import json
from pathlib import Path
records = json.loads(Path("benchmarks/results/local-baseline.json").read_text())
for record in records:
    print(record["queue"], int(record["messages_per_second"]), "msgs/s", round(record["mib_per_second"], 2), "MiB/s")
PY
```
```

- [ ] **Step 5: Commit**

```bash
git add benchmarks/results/README.md benchmarks/results/local-baseline.json README.md
git commit -m "bench: record local queue baseline"
```

## Task 10: Optimize the First Losing Hot Path

**Files:**
- Modify: `src/ring.rs`
- Modify: `src/queue.rs`
- Modify: `benchmarks/results/local-baseline.json`
- Test: `tests/test_queue_basic.py`
- Test: `tests/test_queue_process.py`
- Test: `tests/test_queue_stress.py`

- [ ] **Step 1: Add a benchmark comparison scriptlet to identify the first target**

Run:

```bash
python3 - <<'PY'
import json
from pathlib import Path
records = json.loads(Path("benchmarks/results/local-baseline.json").read_text())
fast = next(r for r in records if r["queue"] == "fast_multiprocessing.Queue")
for record in sorted(records, key=lambda r: r["messages_per_second"], reverse=True):
    print(f"{record['queue']}: {record['messages_per_second']:.0f} msgs/s")
print("fast queue seconds:", fast["seconds"])
print("fast queue topology:", fast["topology"])
print("fast queue payload:", fast["payload_size"])
PY
```

Expected: a sorted throughput list.

- [ ] **Step 2: Apply the first targeted wait-strategy optimization**

Start with reducing wait overhead, because it affects both throughput and p99 latency. In `src/ring.rs`, replace `wait_once` with:

```rust
pub fn wait_once(iteration: u32) {
    if iteration < 256 {
        std::hint::spin_loop();
    } else if iteration < 512 {
        thread::yield_now();
    } else {
        thread::sleep(Duration::from_micros(10));
    }
}
```


- [ ] **Step 3: Run correctness tests after the optimization**

Run:

```bash
cargo test -- --nocapture
python3 -m unittest discover -v
```

Expected: PASS.

- [ ] **Step 4: Refresh benchmark evidence**

Run:

```bash
python3 benchmarks/bench_queues.py --messages 10000 --payload-size 64 --capacity 1024 --slot-size 1024 --topology spsc --json-only > benchmarks/results/local-baseline.json
```

Expected: JSON updated with the current optimized result.

- [ ] **Step 5: Commit**

```bash
git add src/ring.rs benchmarks/results/local-baseline.json
git commit -m "perf: tune queue wait strategy"
```

## Task 11: Final Verification for the First Milestone

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Run the full verification suite**

Run:

```bash
cargo test -- --nocapture
python3 -m unittest discover -v
python3 benchmarks/bench_queues.py --messages 10000 --payload-size 64 --capacity 1024 --slot-size 1024 --topology spsc
```

Expected: Rust tests PASS, Python tests PASS, and benchmark output includes `fast_multiprocessing.Queue`.

- [ ] **Step 2: Check whether the first milestone speed gate is met**

Run:

```bash
python3 - <<'PY'
import json
from pathlib import Path
records = json.loads(Path("benchmarks/results/local-baseline.json").read_text())
fast = next(r for r in records if r["queue"] == "fast_multiprocessing.Queue")
torch = [r for r in records if r["queue"] == "torch.multiprocessing.Queue"]
if torch:
    baseline = torch[0]
else:
    baseline = max((r for r in records if r["queue"] != "fast_multiprocessing.Queue"), key=lambda r: r["messages_per_second"])
ratio = fast["messages_per_second"] / baseline["messages_per_second"]
print("baseline", baseline["queue"])
print("ratio", ratio)
raise SystemExit(0 if ratio > 1.0 else 1)
PY
```

Expected: exit 0 only when the fast queue is faster than Torch if Torch is installed, otherwise faster than the best available Python multiprocessing baseline.

- [ ] **Step 3: Update README with the current milestone status**

If the speed gate passes, add:

```markdown
## Current Milestone Status

The first Rust shared-memory queue milestone passes correctness tests and beats the selected local baseline in `benchmarks/results/local-baseline.json`.
```

If the speed gate fails, add:

```markdown
## Current Milestone Status

The Rust shared-memory queue passes correctness tests, but the latest local benchmark in `benchmarks/results/local-baseline.json` does not yet beat the selected baseline. The next optimization target is the benchmarked hot path with the largest measured gap.
```

- [ ] **Step 4: Commit**

```bash
git add README.md benchmarks/results/local-baseline.json
git commit -m "docs: record first queue milestone status"
```

- [ ] **Step 5: Leave the broader goal active unless all requirements are proven**

Do not mark the overall goal complete after this milestone. Completion requires a faster multiprocessing direction beyond the first queue slice, plus verified evidence against the stated Torch queue target.

## Plan Self-Review

- Spec coverage: Tasks 1-8 implement the package scaffold, bytes queue API, shared memory, MPMC ring, process sharing, stress tests, and benchmark harness required by the design. Tasks 9-11 produce benchmark evidence and the first optimization loop.
- Scope control: The plan intentionally excludes full `multiprocessing.Queue` compatibility, arbitrary Python object serialization, Torch tensor zero-copy, Windows support, and `Process`/`Pool` replacement because the design marks those as later layers.
- Type consistency: The public class is consistently `fast_multiprocessing.Queue`; methods are `put`, `get`, `qsize`, `empty`, `full`, and `close`; queue exceptions are Python `queue.Empty` and `queue.Full`.
- Verification: Correctness is proven by `cargo test -- --nocapture` and `python3 -m unittest discover -v`; performance is proven only by benchmark JSON and the explicit ratio check in Task 11.
