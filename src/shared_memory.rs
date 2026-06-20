#![allow(dead_code)]

use libc::{
    c_void, close, ftruncate, mmap, munmap, off_t, shm_open, shm_unlink, MAP_FAILED, MAP_SHARED,
    O_CREAT, O_EXCL, O_RDWR, PROT_READ, PROT_WRITE,
};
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
        let len =
            NonZeroUsize::new(len).ok_or_else(|| "length must be greater than 0".to_string())?;
        let name = unique_name()?;
        let fd = unsafe { shm_open(name.as_ptr(), O_CREAT | O_EXCL | O_RDWR, 0o600) };
        if fd < 0 {
            return Err(format!(
                "shm_open create failed: {}",
                io::Error::last_os_error()
            ));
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
            Ok(ptr) => Ok(Self {
                name,
                ptr,
                len,
                owner: true,
            }),
            Err(err) => {
                unsafe {
                    shm_unlink(name.as_ptr());
                }
                Err(err)
            }
        }
    }

    pub fn open(name: &str, len: usize) -> Result<Self, String> {
        let len =
            NonZeroUsize::new(len).ok_or_else(|| "length must be greater than 0".to_string())?;
        let name =
            CString::new(name).map_err(|_| "shared memory name contains nul byte".to_string())?;
        let fd = unsafe { shm_open(name.as_ptr(), O_RDWR, 0o600) };
        if fd < 0 {
            return Err(format!(
                "shm_open open failed: {}",
                io::Error::last_os_error()
            ));
        }
        let mapped = map_fd(fd, len.get());
        unsafe {
            close(fd);
        }
        mapped.map(|ptr| Self {
            name,
            ptr,
            len,
            owner: false,
        })
    }

    pub fn name(&self) -> &str {
        self.name
            .to_str()
            .expect("generated shared memory name is valid utf-8")
    }

    #[allow(dead_code)]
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
    CString::new(format!(
        "/fmp_{pid:x}_{:08x}_{:04x}",
        (nanos & 0xffff_ffff) as u32,
        (counter & 0xffff) as u16
    ))
        .map_err(|_| "generated shared memory name contains nul byte".to_string())
}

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
