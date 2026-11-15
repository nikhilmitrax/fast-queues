use crate::error::value_error;
use pyo3::exceptions::PyTypeError;
use pyo3::ffi;
use pyo3::prelude::*;
use std::mem::{size_of, MaybeUninit};

/// Zero-overhead read-only contiguous byte view over `bytes` (via `PyBytes_CheckExact`
/// pointer extraction without `PyBuffer_Release`) or any C-contiguous buffer-protocol
/// object (`bytearray`, `memoryview`, `numpy.ndarray`, `array.array`, etc.).
pub struct ReadBuffer {
    ptr: *const u8,
    len: usize,
    raw_view: Option<ffi::Py_buffer>,
}

impl ReadBuffer {
    #[inline(always)]
    pub fn get(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        let obj_ptr = obj.as_ptr();
        unsafe {
            if ffi::PyBytes_CheckExact(obj_ptr) != 0 {
                let ptr = ffi::PyBytes_AS_STRING(obj_ptr) as *const u8;
                let len = ffi::Py_SIZE(obj_ptr) as usize;
                return Ok(Self {
                    ptr,
                    len,
                    raw_view: None,
                });
            }

            let mut view = MaybeUninit::<ffi::Py_buffer>::zeroed();
            if ffi::PyObject_GetBuffer(obj_ptr, view.as_mut_ptr(), ffi::PyBUF_SIMPLE) == 0 {
                let view = view.assume_init();
                let ptr = if view.buf.is_null() {
                    std::ptr::NonNull::<u8>::dangling().as_ptr()
                } else {
                    view.buf as *const u8
                };
                let len = view.len.max(0) as usize;
                return Ok(Self {
                    ptr,
                    len,
                    raw_view: Some(view),
                });
            }

            // Slow error classification path: distinguish non-contiguous buffers from non-buffers.
            classify_read_buffer_error(obj.py(), obj_ptr)
        }
    }

    /// Extracts a buffer and, when `stride` is omitted, checks whether the object is a 2D+
    /// C-contiguous buffer whose outer row byte-stride can serve as an implicit record stride.
    #[inline]
    pub fn get_with_optional_row_stride(obj: &Bound<'_, PyAny>) -> PyResult<(Self, Option<usize>)> {
        let obj_ptr = obj.as_ptr();
        unsafe {
            if ffi::PyBytes_CheckExact(obj_ptr) != 0 {
                let ptr = ffi::PyBytes_AS_STRING(obj_ptr) as *const u8;
                let len = ffi::Py_SIZE(obj_ptr) as usize;
                return Ok((
                    Self {
                        ptr,
                        len,
                        raw_view: None,
                    },
                    None,
                ));
            }

            let mut view = MaybeUninit::<ffi::Py_buffer>::zeroed();
            if ffi::PyObject_GetBuffer(
                obj_ptr,
                view.as_mut_ptr(),
                ffi::PyBUF_ND | ffi::PyBUF_STRIDES,
            ) == 0
            {
                let view = view.assume_init();
                if ffi::PyBuffer_IsContiguous(&view, b'C' as libc::c_char) == 0 {
                    let mut view_copy = view;
                    ffi::PyBuffer_Release(&mut view_copy);
                    return Err(value_error("buffer must be C-contiguous"));
                }
                let row_stride = if view.ndim >= 2 && !view.strides.is_null() {
                    let s = *view.strides;
                    if s > 0 {
                        Some(s as usize)
                    } else {
                        None
                    }
                } else {
                    None
                };
                let ptr = if view.buf.is_null() {
                    std::ptr::NonNull::<u8>::dangling().as_ptr()
                } else {
                    view.buf as *const u8
                };
                let len = view.len.max(0) as usize;
                return Ok((
                    Self {
                        ptr,
                        len,
                        raw_view: Some(view),
                    },
                    row_stride,
                ));
            }

            classify_read_buffer_error(obj.py(), obj_ptr).map(|b| (b, None))
        }
    }

    #[inline(always)]
    pub fn addr(&self) -> usize {
        self.ptr as usize
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len
    }
}

impl Drop for ReadBuffer {
    #[inline(always)]
    fn drop(&mut self) {
        if let Some(mut view) = self.raw_view.take() {
            unsafe {
                ffi::PyBuffer_Release(&mut view);
            }
        }
    }
}

/// Fast writable C-contiguous buffer extractor (`PyBUF_WRITABLE`).
pub struct WriteBuffer {
    ptr: *mut u8,
    len: usize,
    raw_view: ffi::Py_buffer,
}

impl WriteBuffer {
    #[inline(always)]
    pub fn get(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        let obj_ptr = obj.as_ptr();
        unsafe {
            let mut view = MaybeUninit::<ffi::Py_buffer>::zeroed();
            if ffi::PyObject_GetBuffer(obj_ptr, view.as_mut_ptr(), ffi::PyBUF_WRITABLE) == 0 {
                let view = view.assume_init();
                let ptr = if view.buf.is_null() {
                    std::ptr::NonNull::<u8>::dangling().as_ptr()
                } else {
                    view.buf as *mut u8
                };
                let len = view.len.max(0) as usize;
                return Ok(Self {
                    ptr,
                    len,
                    raw_view: view,
                });
            }

            classify_write_buffer_error(obj.py(), obj_ptr)
        }
    }

    #[inline]
    pub fn get_with_optional_row_stride(obj: &Bound<'_, PyAny>) -> PyResult<(Self, Option<usize>)> {
        let obj_ptr = obj.as_ptr();
        unsafe {
            let mut view = MaybeUninit::<ffi::Py_buffer>::zeroed();
            if ffi::PyObject_GetBuffer(
                obj_ptr,
                view.as_mut_ptr(),
                ffi::PyBUF_WRITABLE | ffi::PyBUF_ND | ffi::PyBUF_STRIDES,
            ) == 0
            {
                let view = view.assume_init();
                if ffi::PyBuffer_IsContiguous(&view, b'C' as libc::c_char) == 0 {
                    let mut view_copy = view;
                    ffi::PyBuffer_Release(&mut view_copy);
                    return Err(value_error("buffer must be C-contiguous"));
                }
                let row_stride = if view.ndim >= 2 && !view.strides.is_null() {
                    let s = *view.strides;
                    if s > 0 {
                        Some(s as usize)
                    } else {
                        None
                    }
                } else {
                    None
                };
                let ptr = if view.buf.is_null() {
                    std::ptr::NonNull::<u8>::dangling().as_ptr()
                } else {
                    view.buf as *mut u8
                };
                let len = view.len.max(0) as usize;
                return Ok((
                    Self {
                        ptr,
                        len,
                        raw_view: view,
                    },
                    row_stride,
                ));
            }

            classify_write_buffer_error(obj.py(), obj_ptr)
        }
    }

    #[inline(always)]
    pub fn addr(&self) -> usize {
        self.ptr as usize
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len
    }
}

impl Drop for WriteBuffer {
    #[inline(always)]
    fn drop(&mut self) {
        unsafe {
            ffi::PyBuffer_Release(&mut self.raw_view);
        }
    }
}

/// Writable `uint64` (`Q` or 8-byte `L`) lengths buffer for `get_batch_into(..., lengths=...)`.
pub struct WritableLengthBuffer {
    raw_view: ffi::Py_buffer,
    addr: usize,
}

impl WritableLengthBuffer {
    #[inline]
    pub fn get(lengths: &Bound<'_, PyAny>, max_messages: usize) -> PyResult<Self> {
        let required_len = size_of::<u64>()
            .checked_mul(max_messages)
            .ok_or_else(|| value_error("required lengths buffer length overflow"))?;
        let obj_ptr = lengths.as_ptr();
        unsafe {
            let mut view = MaybeUninit::<ffi::Py_buffer>::zeroed();
            if ffi::PyObject_GetBuffer(
                obj_ptr,
                view.as_mut_ptr(),
                ffi::PyBUF_WRITABLE | ffi::PyBUF_FORMAT | ffi::PyBUF_ND | ffi::PyBUF_STRIDES,
            ) != 0
            {
                return classify_lengths_buffer_error(lengths.py(), obj_ptr);
            }
            let mut view = view.assume_init();
            if ffi::PyBuffer_IsContiguous(&view, b'C' as libc::c_char) == 0 {
                ffi::PyBuffer_Release(&mut view);
                return Err(value_error("lengths buffer must be C-contiguous"));
            }
            if view.ndim != 1 {
                ffi::PyBuffer_Release(&mut view);
                return Err(value_error("lengths buffer must be one-dimensional"));
            }
            let itemsize = view.itemsize as usize;
            let valid_u64_format = if view.format.is_null() {
                false
            } else {
                let fmt = std::ffi::CStr::from_ptr(view.format).to_bytes();
                let code = fmt.strip_prefix(b"@").unwrap_or(fmt);
                itemsize == size_of::<u64>() && (code == b"Q" || code == b"L")
            };
            if !valid_u64_format {
                ffi::PyBuffer_Release(&mut view);
                return Err(value_error("lengths buffer must have native uint64 format"));
            }
            let len_bytes = view.len.max(0) as usize;
            if len_bytes < required_len {
                ffi::PyBuffer_Release(&mut view);
                return Err(value_error(format!(
                    "lengths buffer length {len_bytes} is smaller than required {required_len}"
                )));
            }
            let addr = view.buf as usize;
            Ok(Self {
                raw_view: view,
                addr,
            })
        }
    }

    #[inline(always)]
    pub fn addr(&self) -> usize {
        self.addr
    }
}

impl Drop for WritableLengthBuffer {
    #[inline(always)]
    fn drop(&mut self) {
        unsafe {
            ffi::PyBuffer_Release(&mut self.raw_view);
        }
    }
}

#[cold]
unsafe fn classify_read_buffer_error(
    py: Python<'_>,
    obj_ptr: *mut ffi::PyObject,
) -> PyResult<ReadBuffer> {
    unsafe {
        ffi::PyErr_Clear();
        let mut probe = MaybeUninit::<ffi::Py_buffer>::zeroed();
        if ffi::PyObject_GetBuffer(obj_ptr, probe.as_mut_ptr(), ffi::PyBUF_FULL_RO) == 0 {
            let mut probe = probe.assume_init();
            let is_c = ffi::PyBuffer_IsContiguous(&probe, b'C' as libc::c_char) != 0;
            ffi::PyBuffer_Release(&mut probe);
            if !is_c {
                return Err(value_error("buffer must be C-contiguous"));
            }
        }
        let err = PyErr::take(py)
            .unwrap_or_else(|| PyTypeError::new_err("a bytes-like object is required"));
        Err(err)
    }
}

#[cold]
unsafe fn classify_write_buffer_error<T>(
    py: Python<'_>,
    obj_ptr: *mut ffi::PyObject,
) -> PyResult<T> {
    unsafe {
        ffi::PyErr_Clear();
        let mut probe = MaybeUninit::<ffi::Py_buffer>::zeroed();
        if ffi::PyObject_GetBuffer(obj_ptr, probe.as_mut_ptr(), ffi::PyBUF_FULL_RO) == 0 {
            let mut probe = probe.assume_init();
            let readonly = probe.readonly != 0;
            let is_c = ffi::PyBuffer_IsContiguous(&probe, b'C' as libc::c_char) != 0;
            ffi::PyBuffer_Release(&mut probe);
            if readonly {
                return Err(value_error("buffer must be writable"));
            }
            if !is_c {
                return Err(value_error("buffer must be C-contiguous"));
            }
        }
        let err = PyErr::take(py)
            .unwrap_or_else(|| PyTypeError::new_err("a writable bytes-like object is required"));
        Err(err)
    }
}

#[cold]
unsafe fn classify_lengths_buffer_error(
    py: Python<'_>,
    obj_ptr: *mut ffi::PyObject,
) -> PyResult<WritableLengthBuffer> {
    unsafe {
        ffi::PyErr_Clear();
        let mut probe = MaybeUninit::<ffi::Py_buffer>::zeroed();
        if ffi::PyObject_GetBuffer(obj_ptr, probe.as_mut_ptr(), ffi::PyBUF_FULL_RO) == 0 {
            let mut probe = probe.assume_init();
            let readonly = probe.readonly != 0;
            let is_c = ffi::PyBuffer_IsContiguous(&probe, b'C' as libc::c_char) != 0;
            ffi::PyBuffer_Release(&mut probe);
            if readonly {
                return Err(value_error("lengths buffer must be writable"));
            }
            if !is_c {
                return Err(value_error("lengths buffer must be C-contiguous"));
            }
        }
        let err = PyErr::take(py)
            .unwrap_or_else(|| PyTypeError::new_err("a writable uint64 buffer is required"));
        Err(err)
    }
}
