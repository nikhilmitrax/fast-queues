use crate::error::value_error;
use pyo3::ffi;
use pyo3::prelude::*;
use std::ffi::c_char;
use std::mem::size_of;
use std::mem::MaybeUninit;

pub(crate) struct WritableLengthBuffer {
    view: ffi::Py_buffer,
}

impl WritableLengthBuffer {
    pub(crate) fn get(lengths: &Bound<'_, PyAny>, required_len: usize) -> PyResult<Self> {
        let mut view = MaybeUninit::<ffi::Py_buffer>::uninit();
        let rc = unsafe {
            ffi::PyObject_GetBuffer(lengths.as_ptr(), view.as_mut_ptr(), ffi::PyBUF_FULL_RO)
        };
        if rc != 0 {
            return Err(PyErr::fetch(lengths.py()));
        }

        let buffer = Self {
            view: unsafe { view.assume_init() },
        };
        if buffer.len_bytes() < required_len {
            return Err(value_error(format!(
                "lengths buffer length {} is smaller than required {}",
                buffer.len_bytes(),
                required_len
            )));
        }
        if buffer.view.readonly != 0 {
            return Err(value_error("lengths buffer must be writable"));
        }
        if unsafe { ffi::PyBuffer_IsContiguous(&buffer.view, b'C' as c_char) } == 0 {
            return Err(value_error("lengths buffer must be C-contiguous"));
        }

        Ok(buffer)
    }

    #[inline(always)]
    pub(crate) fn buf_addr(&self) -> usize {
        self.view.buf as usize
    }

    #[inline(always)]
    fn len_bytes(&self) -> usize {
        self.view.len as usize
    }
}

impl Drop for WritableLengthBuffer {
    fn drop(&mut self) {
        unsafe {
            ffi::PyBuffer_Release(&mut self.view);
        }
    }
}

#[inline(always)]
pub(crate) unsafe fn fill_repeated_u64_lengths(lengths_addr: usize, len: usize, count: usize) {
    debug_assert_ne!(count, 0);
    unsafe {
        let target = lengths_addr as *mut u8;
        let record_size = size_of::<u64>();
        std::ptr::write_unaligned(target as *mut u64, len as u64);
        let mut filled = 1;
        let mut target_ptr = target.add(record_size);
        while filled < count {
            let copy_count = filled.min(count - filled);
            let copy_bytes = copy_count * record_size;
            std::ptr::copy_nonoverlapping(target, target_ptr, copy_bytes);
            filled += copy_count;
            target_ptr = target_ptr.add(copy_bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fill_repeated_u64_lengths;
    use std::mem::size_of;

    fn read_unaligned_u64_at(bytes: &[u8], offset: usize) -> u64 {
        let mut raw = [0_u8; size_of::<u64>()];
        raw.copy_from_slice(&bytes[offset..offset + size_of::<u64>()]);
        u64::from_ne_bytes(raw)
    }

    #[test]
    fn fill_repeated_u64_lengths_writes_unaligned_offsets() {
        let mut bytes = vec![0xAA_u8; 1 + 3 * size_of::<u64>() + 1];
        let start = 1;

        unsafe {
            fill_repeated_u64_lengths(bytes.as_mut_ptr().add(start) as usize, 64, 3);
        }

        assert_eq!(bytes[0], 0xAA);
        assert_eq!(bytes[bytes.len() - 1], 0xAA);
        assert_eq!(read_unaligned_u64_at(&bytes, start), 64);
        assert_eq!(read_unaligned_u64_at(&bytes, start + size_of::<u64>()), 64);
        assert_eq!(
            read_unaligned_u64_at(&bytes, start + 2 * size_of::<u64>()),
            64
        );
    }

    #[test]
    fn fill_repeated_u64_lengths_writes_single_count() {
        let mut bytes = [0xAA_u8; 2 * size_of::<u64>()];

        unsafe {
            fill_repeated_u64_lengths(bytes.as_mut_ptr() as usize, 64, 1);
        }

        assert_eq!(read_unaligned_u64_at(&bytes, 0), 64);
        assert_eq!(&bytes[size_of::<u64>()..], &[0xAA_u8; size_of::<u64>()]);
    }
}
