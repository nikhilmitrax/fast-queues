use crate::error::{closed_error, value_error};
use crate::fixed_spsc_ring::FixedSpscRing;
use crate::ring::SharedRing;
use crate::spsc_ring::SpscRing;
use pyo3::exceptions::{PyBufferError, PyRuntimeError};
use pyo3::ffi;
use pyo3::prelude::*;
use std::ffi::{c_int, c_void};
use std::sync::{Arc, Mutex};

#[inline]
fn current_pid() -> u32 {
    unsafe { libc::getpid() as u32 }
}

pub(crate) enum OwnedReadClaim {
    Mpmc {
        ring: Arc<SharedRing>,
        slot_addr: usize,
        pos: u64,
        ptr_addr: usize,
        len: usize,
    },
    Spsc {
        ring: Arc<SpscRing>,
        pos: u64,
        ptr_addr: usize,
        len: usize,
    },
    FixedSpsc {
        ring: Arc<FixedSpscRing>,
        pos: u64,
        ptr_addr: usize,
        len: usize,
    },
}

impl OwnedReadClaim {
    #[inline(always)]
    fn ptr_and_len(&self) -> (*const u8, usize) {
        match self {
            Self::Mpmc { ptr_addr, len, .. }
            | Self::Spsc { ptr_addr, len, .. }
            | Self::FixedSpsc { ptr_addr, len, .. } => (*ptr_addr as *const u8, *len),
        }
    }

    #[inline]
    fn release(self) {
        match self {
            Self::Mpmc {
                ring,
                slot_addr,
                pos,
                ..
            } => unsafe {
                ring.release_get_raw(slot_addr, pos);
            },
            Self::Spsc { ring, pos, .. } => {
                unsafe {
                    ring.release_get_raw(pos);
                }
                ring.end_consumer_claim();
            }
            Self::FixedSpsc { ring, pos, .. } => {
                unsafe {
                    ring.release_get_raw(pos);
                }
                ring.end_consumer_claim();
            }
        }
    }
}

enum OwnedWriteClaimInner {
    Spsc {
        ring: Arc<SpscRing>,
        index: usize,
        pos: u64,
        ptr_addr: usize,
        slot_size: usize,
    },
    FixedSpsc {
        ring: Arc<FixedSpscRing>,
        pos: u64,
        ptr_addr: usize,
        record_size: usize,
    },
}

pub(crate) struct OwnedWriteClaim {
    inner: Option<OwnedWriteClaimInner>,
    owner_pid: u32,
}

impl OwnedWriteClaim {
    pub(crate) fn spsc(
        ring: Arc<SpscRing>,
        index: usize,
        pos: u64,
        ptr_addr: usize,
        slot_size: usize,
    ) -> Self {
        Self {
            inner: Some(OwnedWriteClaimInner::Spsc {
                ring,
                index,
                pos,
                ptr_addr,
                slot_size,
            }),
            owner_pid: current_pid(),
        }
    }

    pub(crate) fn fixed_spsc(
        ring: Arc<FixedSpscRing>,
        pos: u64,
        ptr_addr: usize,
        record_size: usize,
    ) -> Self {
        Self {
            inner: Some(OwnedWriteClaimInner::FixedSpsc {
                ring,
                pos,
                ptr_addr,
                record_size,
            }),
            owner_pid: current_pid(),
        }
    }

    #[inline(always)]
    fn ptr_and_capacity(&self) -> (*mut u8, usize, bool) {
        match self.inner.as_ref().expect("active write claim") {
            OwnedWriteClaimInner::Spsc {
                ptr_addr,
                slot_size,
                ..
            } => (*ptr_addr as *mut u8, *slot_size, false),
            OwnedWriteClaimInner::FixedSpsc {
                ptr_addr,
                record_size,
                ..
            } => (*ptr_addr as *mut u8, *record_size, true),
        }
    }

    #[inline]
    fn publish(mut self, len: usize) -> PyResult<()> {
        if current_pid() != self.owner_pid {
            self.inner.take();
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        match self.inner.take() {
            Some(OwnedWriteClaimInner::Spsc {
                ring, index, pos, ..
            }) => {
                let closed = ring.is_closed();
                if !closed {
                    unsafe {
                        ring.publish_put_raw(index, pos, len);
                    }
                }
                ring.end_producer_claim();
                if closed {
                    Err(closed_error())
                } else {
                    Ok(())
                }
            }
            Some(OwnedWriteClaimInner::FixedSpsc { ring, pos, .. }) => {
                let closed = ring.is_closed();
                if !closed {
                    unsafe {
                        ring.publish_put_raw(pos);
                    }
                }
                ring.end_producer_claim();
                if closed {
                    Err(closed_error())
                } else {
                    Ok(())
                }
            }
            None => Ok(()),
        }
    }
}

impl Drop for OwnedWriteClaim {
    fn drop(&mut self) {
        if current_pid() != self.owner_pid {
            self.inner.take();
            return;
        }
        match self.inner.take() {
            Some(OwnedWriteClaimInner::Spsc { ring, .. }) => ring.end_producer_claim(),
            Some(OwnedWriteClaimInner::FixedSpsc { ring, .. }) => ring.end_producer_claim(),
            None => {}
        }
    }
}

struct ReadViewState {
    claim: Option<OwnedReadClaim>,
    active_mv: Option<Py<PyAny>>,
    owner_pid: u32,
    exports: usize,
    entered: bool,
    closing: bool,
    release_on_zero_exports: bool,
}

impl Drop for ReadViewState {
    fn drop(&mut self) {
        if self.exports == 0 && current_pid() == self.owner_pid {
            if let Some(claim) = self.claim.take() {
                claim.release();
            }
        }
    }
}

/// Zero-copy read-only context manager over a claimed shared-memory queue slot.
///
/// Entering `with q.claim_get() as view:` yields a read-only `memoryview` directly
/// backed by the ring slot without copying bytes. Exiting the `with` block releases
/// the `memoryview` and returns the slot to producers.
#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct SlotReadView {
    state: Mutex<ReadViewState>,
    len: usize,
    owner_pid: u32,
}

impl SlotReadView {
    pub(crate) fn new(claim: OwnedReadClaim) -> Self {
        let (_, len) = claim.ptr_and_len();
        let owner_pid = current_pid();
        Self {
            state: Mutex::new(ReadViewState {
                claim: Some(claim),
                active_mv: None,
                owner_pid,
                exports: 0,
                entered: false,
                closing: false,
                release_on_zero_exports: false,
            }),
            len,
            owner_pid,
        }
    }
}

#[pymethods]
impl SlotReadView {
    #[getter]
    pub fn nbytes(&self) -> usize {
        self.len
    }

    pub fn __len__(&self) -> usize {
        self.len
    }

    pub fn release(&self, py: Python<'_>) -> PyResult<()> {
        if current_pid() != self.owner_pid {
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        let mv = {
            let mut guard = self.state.lock().unwrap();
            guard.closing = true;
            guard.active_mv.take()
        };
        if let Some(mv) = mv {
            let _ = mv.bind(py).call_method0("release");
        }
        let claim = {
            let mut guard = self.state.lock().unwrap();
            if guard.exports == 0 {
                guard.claim.take()
            } else {
                guard.release_on_zero_exports = true;
                return Err(PyBufferError::new_err(
                    "cannot release claimed slot while exported buffer views remain open",
                ));
            }
        };
        if let Some(claim) = claim {
            claim.release();
        }
        Ok(())
    }

    fn __enter__(slf: Bound<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        if current_pid() != slf.get().owner_pid {
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        {
            let mut guard = slf.get().state.lock().unwrap();
            if guard.closing || guard.claim.is_none() {
                return Err(PyRuntimeError::new_err(
                    "claimed slot view is already closed",
                ));
            }
            if guard.entered {
                return Err(PyRuntimeError::new_err(
                    "claimed slot view is already entered",
                ));
            }
            guard.entered = true;
        }

        let mv_ptr = unsafe { ffi::PyMemoryView_FromObject(slf.as_ptr()) };
        if mv_ptr.is_null() {
            return Err(PyErr::fetch(slf.py()));
        }
        let mv = unsafe { Bound::from_owned_ptr(slf.py(), mv_ptr) };
        {
            let mut guard = slf.get().state.lock().unwrap();
            guard.active_mv = Some(mv.clone().unbind());
        }
        Ok(mv)
    }

    #[pyo3(signature = (exc_type = None, _exc_value = None, _traceback = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc_value: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let had_exc = exc_type.is_some_and(|e| !e.is_none());
        match self.release(py) {
            Ok(()) => Ok(false),
            Err(_) if had_exc => Ok(false),
            Err(err) => Err(err),
        }
    }

    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        if current_pid() != slf.get().owner_pid {
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        let mut guard = slf.get().state.lock().unwrap();
        if guard.closing {
            return Err(PyBufferError::new_err("claimed slot view is closed"));
        }
        let Some(claim) = guard.claim.as_ref() else {
            return Err(PyBufferError::new_err("claimed slot view is closed"));
        };
        let (ptr, len) = claim.ptr_and_len();
        let buf_ptr = if len == 0 {
            std::ptr::null_mut()
        } else {
            ptr as *mut c_void
        };
        let rc = unsafe {
            ffi::PyBuffer_FillInfo(
                view,
                slf.as_ptr(),
                buf_ptr,
                len as ffi::Py_ssize_t,
                1,
                flags,
            )
        };
        if rc != 0 {
            return Err(PyErr::fetch(slf.py()));
        }
        guard.exports += 1;
        Ok(())
    }

    unsafe fn __releasebuffer__(&self, _view: *mut ffi::Py_buffer) {
        let claim = {
            let mut guard = self.state.lock().unwrap();
            guard.exports = guard.exports.saturating_sub(1);
            if guard.exports == 0 && guard.release_on_zero_exports {
                guard.claim.take()
            } else {
                None
            }
        };
        if let Some(claim) = claim {
            if current_pid() == self.owner_pid {
                claim.release();
            }
        }
    }
}

struct WriteViewState {
    claim: Option<OwnedWriteClaim>,
    active_mv: Option<Py<PyAny>>,
    view_len: usize,
    commit_len: Option<usize>,
    exports: usize,
    entered: bool,
    closing: bool,
    aborted: bool,
    drop_on_zero_exports: bool,
}

/// Zero-copy writable context manager over a claimed SPSC producer slot.
///
/// Entering `with q.claim_put(length=...) as view:` yields a writable `memoryview`
/// directly backed by the producer slot in shared memory. On normal exit, the slot
/// is published with zero intermediate copies; if an exception escapes the `with`
/// block (or `abort()` is called), the slot is left unpublished.
#[pyclass(module = "fast_multiprocessing._rust", frozen)]
pub struct SlotWriteView {
    state: Mutex<WriteViewState>,
    capacity_bytes: usize,
    fixed_record: bool,
    owner_pid: u32,
}

impl SlotWriteView {
    pub(crate) fn new(claim: OwnedWriteClaim, view_len: usize, commit_len: Option<usize>) -> Self {
        let (_, cap, fixed) = claim.ptr_and_capacity();
        Self {
            state: Mutex::new(WriteViewState {
                claim: Some(claim),
                active_mv: None,
                view_len,
                commit_len,
                exports: 0,
                entered: false,
                closing: false,
                aborted: false,
                drop_on_zero_exports: false,
            }),
            capacity_bytes: cap,
            fixed_record: fixed,
            owner_pid: current_pid(),
        }
    }

    fn finish(&self, py: Python<'_>, publish: bool) -> PyResult<()> {
        if current_pid() != self.owner_pid {
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        let mv = {
            let mut guard = self.state.lock().unwrap();
            guard.closing = true;
            if !publish {
                guard.aborted = true;
            }
            guard.active_mv.take()
        };
        if let Some(mv) = mv {
            let _ = mv.bind(py).call_method0("release");
        }
        let mut guard = self.state.lock().unwrap();
        if guard.exports > 0 {
            guard.aborted = true;
            guard.drop_on_zero_exports = true;
            // Keep `guard.claim` alive until all leaked buffer exports are released so
            // the producer slot claim flag stays locked while memory is mapped.
            return Err(PyBufferError::new_err(
                "cannot publish claimed slot while exported buffer views remain open",
            ));
        }
        let aborted = guard.aborted;
        let commit_len = guard.commit_len;
        if publish && !aborted {
            let Some(len) = commit_len else {
                guard.aborted = true;
                let claim = guard.claim.take();
                drop(guard);
                drop(claim);
                return Err(value_error(
                    "claim_put(length=None) requires commit(length) or abort() before exiting",
                ));
            };
            let claim = guard.claim.take();
            drop(guard);
            if let Some(claim) = claim {
                claim.publish(len)?;
            }
            return Ok(());
        }
        let claim = guard.claim.take();
        drop(guard);
        drop(claim);
        Ok(())
    }
}

#[pymethods]
impl SlotWriteView {
    #[getter]
    pub fn slot_size(&self) -> usize {
        self.capacity_bytes
    }

    #[getter]
    pub fn nbytes(&self) -> Option<usize> {
        self.state.lock().unwrap().commit_len
    }

    pub fn __len__(&self) -> usize {
        self.state.lock().unwrap().view_len
    }

    /// Sets the exact byte length to publish when the `with` block exits cleanly
    /// (for variable-size `SpscQueue` claims).
    pub fn commit(&self, length: usize) -> PyResult<()> {
        if current_pid() != self.owner_pid {
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        let mut guard = self.state.lock().unwrap();
        if self.fixed_record {
            if length != self.capacity_bytes {
                return Err(value_error(format!(
                    "length {} must equal record_size {}",
                    length, self.capacity_bytes
                )));
            }
        } else if length > guard.view_len {
            return Err(value_error(format!(
                "length {} exceeds claimed view length {}",
                length, guard.view_len
            )));
        }
        if guard.closing || guard.claim.is_none() {
            return Err(PyRuntimeError::new_err(
                "claimed slot view is already closed",
            ));
        }
        guard.commit_len = Some(length);
        Ok(())
    }

    /// Cancels this producer slot claim so exiting the `with` block does not publish a message.
    pub fn abort(&self) {
        if current_pid() != self.owner_pid {
            return;
        }
        let claim = {
            let mut guard = self.state.lock().unwrap();
            guard.aborted = true;
            if guard.exports == 0 && !guard.entered {
                guard.closing = true;
                guard.claim.take()
            } else {
                None
            }
        };
        drop(claim);
    }

    fn __enter__(slf: Bound<'_, Self>) -> PyResult<Bound<'_, PyAny>> {
        if current_pid() != slf.get().owner_pid {
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        {
            let mut guard = slf.get().state.lock().unwrap();
            if guard.closing || guard.claim.is_none() {
                return Err(PyRuntimeError::new_err(
                    "claimed slot view is already closed",
                ));
            }
            if guard.entered {
                return Err(PyRuntimeError::new_err(
                    "claimed slot view is already entered",
                ));
            }
            guard.entered = true;
        }

        let mv_ptr = unsafe { ffi::PyMemoryView_FromObject(slf.as_ptr()) };
        if mv_ptr.is_null() {
            return Err(PyErr::fetch(slf.py()));
        }
        let mv = unsafe { Bound::from_owned_ptr(slf.py(), mv_ptr) };
        {
            let mut guard = slf.get().state.lock().unwrap();
            guard.active_mv = Some(mv.clone().unbind());
        }
        Ok(mv)
    }

    #[pyo3(signature = (exc_type = None, _exc_value = None, _traceback = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc_value: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let had_exc = exc_type.is_some_and(|e| !e.is_none());
        match self.finish(py, !had_exc) {
            Ok(()) => Ok(false),
            Err(_) if had_exc => Ok(false),
            Err(err) => Err(err),
        }
    }

    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        if current_pid() != slf.get().owner_pid {
            return Err(PyRuntimeError::new_err(
                "claimed slot view cannot be used from a forked child process",
            ));
        }
        let mut guard = slf.get().state.lock().unwrap();
        if guard.closing {
            return Err(PyBufferError::new_err("claimed slot view is closed"));
        }
        let Some(claim) = guard.claim.as_ref() else {
            return Err(PyBufferError::new_err("claimed slot view is closed"));
        };
        let (ptr, _, _) = claim.ptr_and_capacity();
        let len = guard.view_len;
        let buf_ptr = if len == 0 {
            std::ptr::null_mut()
        } else {
            ptr as *mut c_void
        };
        let rc = unsafe {
            ffi::PyBuffer_FillInfo(
                view,
                slf.as_ptr(),
                buf_ptr,
                len as ffi::Py_ssize_t,
                0,
                flags,
            )
        };
        if rc != 0 {
            return Err(PyErr::fetch(slf.py()));
        }
        guard.exports += 1;
        Ok(())
    }

    unsafe fn __releasebuffer__(&self, _view: *mut ffi::Py_buffer) {
        let claim = {
            let mut guard = self.state.lock().unwrap();
            guard.exports = guard.exports.saturating_sub(1);
            if guard.exports == 0 && guard.drop_on_zero_exports {
                guard.claim.take()
            } else {
                None
            }
        };
        drop(claim);
    }
}
