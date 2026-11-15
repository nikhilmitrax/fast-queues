#[cfg(any(not(any(miri, loom)), test))]
use crate::layout::os_page_size;
#[cfg(not(any(miri, loom)))]
use libc::{
    c_void, close, fstat, ftruncate, getpid, mmap, munmap, off_t, shm_open, shm_unlink, stat,
    EEXIST, MAP_ANON, MAP_FAILED, MAP_FIXED, MAP_PRIVATE, MAP_SHARED, O_CREAT, O_EXCL, O_RDWR,
    PROT_NONE, PROT_READ, PROT_WRITE,
};
use std::ffi::CString;
#[cfg(not(any(miri, loom)))]
use std::io;
use std::num::NonZeroUsize;
use std::ptr::NonNull;
#[cfg(not(any(miri, loom)))]
use std::sync::atomic::AtomicU8;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(any(miri, loom)))]
use std::time::{SystemTime, UNIX_EPOCH};

static NAME_COUNTER: AtomicU64 = AtomicU64::new(0);
#[cfg_attr(all(any(miri, loom), not(test)), allow(dead_code))]
const PREFAULT_MAX_BYTES: usize = 32 * 1024 * 1024;

#[cfg(any(miri, loom))]
mod sim_shm {
    use std::alloc::{alloc_zeroed, dealloc, handle_alloc_error, Layout};
    use std::collections::HashMap;
    use std::num::NonZeroUsize;
    use std::ptr::NonNull;
    use std::sync::{Arc, Mutex};

    #[derive(Debug)]
    pub(super) struct SimShm {
        pub(super) ptr: NonNull<u8>,
        layout: Layout,
        pub(super) len: NonZeroUsize,
    }

    unsafe impl Send for SimShm {}
    unsafe impl Sync for SimShm {}

    impl Drop for SimShm {
        fn drop(&mut self) {
            unsafe {
                dealloc(self.ptr.as_ptr(), self.layout);
            }
        }
    }

    static REGISTRY: Mutex<Option<HashMap<String, Arc<SimShm>>>> = Mutex::new(None);

    pub(super) fn create(name: &str, len: NonZeroUsize) -> Result<Arc<SimShm>, String> {
        let layout = Layout::from_size_align(len.get(), 4096)
            .map_err(|_| "invalid simulated shared memory layout".to_string())?;
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| handle_alloc_error(layout));
        let seg = Arc::new(SimShm { ptr, layout, len });
        let mut guard = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
        let map = guard.get_or_insert_with(HashMap::new);
        if map.contains_key(name) {
            drop(guard);
            return Err("shm_open create failed: simulated entry already exists".to_string());
        }
        map.insert(name.to_owned(), Arc::clone(&seg));
        Ok(seg)
    }

    pub(super) fn open(name: &str, len: NonZeroUsize) -> Result<Arc<SimShm>, String> {
        let guard = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
        let Some(map) = guard.as_ref() else {
            return Err("shm_open open failed: simulated segment not found".to_string());
        };
        let Some(seg) = map.get(name) else {
            return Err("shm_open open failed: simulated segment not found".to_string());
        };
        if seg.len.get() < len.get() {
            return Err(format!(
                "shared memory segment length {} is smaller than expected {}",
                seg.len.get(),
                len.get()
            ));
        }
        Ok(Arc::clone(seg))
    }

    pub(super) fn unlink(name: &str) {
        let removed = {
            let mut guard = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(map) = guard.as_mut() {
                let entry = map.remove(name);
                if map.is_empty() {
                    *guard = None;
                }
                entry
            } else {
                None
            }
        };
        drop(removed);
    }
}

#[derive(Debug)]
pub struct SharedMemory {
    name: CString,
    ptr: NonNull<u8>,
    len: NonZeroUsize,
    #[cfg(not(any(miri, loom)))]
    mapped_len: NonZeroUsize,
    mirrored: bool,
    owner_pid: Option<u32>,
    #[cfg(any(miri, loom))]
    _sim: std::sync::Arc<sim_shm::SimShm>,
}

unsafe impl Send for SharedMemory {}
unsafe impl Sync for SharedMemory {}

impl SharedMemory {
    #[allow(dead_code)]
    pub fn create(len: usize) -> Result<Self, String> {
        Self::create_ring(len, 0, 0)
    }

    #[cfg(any(miri, loom))]
    pub fn create_ring(
        len: usize,
        _payload_offset: usize,
        _mirror_len: usize,
    ) -> Result<Self, String> {
        let len =
            NonZeroUsize::new(len).ok_or_else(|| "length must be greater than 0".to_string())?;
        let name = unique_name()?;
        let name_str = name
            .to_str()
            .map_err(|_| "generated shared memory name contains invalid utf-8".to_string())?;
        let sim = sim_shm::create(name_str, len)?;
        #[cfg(test)]
        if len.get() <= PREFAULT_MAX_BYTES {
            crate::test_hooks::record_writable_prefault();
        }
        Ok(Self {
            name,
            ptr: sim.ptr,
            len,
            mirrored: false,
            owner_pid: Some(1),
            _sim: sim,
        })
    }

    #[cfg(not(any(miri, loom)))]
    pub fn create_ring(
        len: usize,
        payload_offset: usize,
        mirror_len: usize,
    ) -> Result<Self, String> {
        let len =
            NonZeroUsize::new(len).ok_or_else(|| "length must be greater than 0".to_string())?;

        let (name, fd) = create_unique_shm_fd()?;
        let truncate_result = unsafe { ftruncate(fd, len.get() as off_t) };
        if truncate_result != 0 {
            let err = io::Error::last_os_error();
            unsafe {
                close(fd);
                shm_unlink(name.as_ptr());
            }
            return Err(format!("ftruncate failed: {err}"));
        }

        #[cfg(target_os = "linux")]
        {
            // `posix_fallocate` may be interrupted by a signal on large tmpfs segments.
            let falloc_rc = loop {
                let rc = unsafe { libc::posix_fallocate(fd, 0, len.get() as off_t) };
                if rc != libc::EINTR {
                    break rc;
                }
            };
            if falloc_rc != 0 {
                let err = io::Error::from_raw_os_error(falloc_rc);
                unsafe {
                    close(fd);
                    shm_unlink(name.as_ptr());
                }
                return Err(format!("posix_fallocate failed: {err}"));
            }
        }

        let mapped = map_fd_with_optional_mirror(fd, len.get(), payload_offset, mirror_len);
        unsafe {
            close(fd);
        }
        match mapped {
            Ok((ptr, mapped_len, mirrored)) => {
                prefault_writable(ptr.as_ptr(), len.get());
                Ok(Self {
                    name,
                    ptr,
                    len,
                    mapped_len,
                    mirrored,
                    owner_pid: Some(unsafe { getpid() as u32 }),
                })
            }
            Err(err) => {
                unsafe {
                    shm_unlink(name.as_ptr());
                }
                Err(err)
            }
        }
    }

    #[allow(dead_code)]
    pub fn open(name: &str, len: usize) -> Result<Self, String> {
        Self::open_ring(name, len, 0, 0)
    }

    #[cfg(any(miri, loom))]
    pub fn open_ring(
        name: &str,
        len: usize,
        _payload_offset: usize,
        _mirror_len: usize,
    ) -> Result<Self, String> {
        let len =
            NonZeroUsize::new(len).ok_or_else(|| "length must be greater than 0".to_string())?;
        let name =
            CString::new(name).map_err(|_| "shared memory name contains nul byte".to_string())?;
        let name_str = name
            .to_str()
            .map_err(|_| "shared memory name is not valid utf-8".to_string())?;
        let sim = sim_shm::open(name_str, len)?;
        Ok(Self {
            name,
            ptr: sim.ptr,
            len,
            mirrored: false,
            owner_pid: None,
            _sim: sim,
        })
    }

    #[cfg(not(any(miri, loom)))]
    pub fn open_ring(
        name: &str,
        len: usize,
        payload_offset: usize,
        mirror_len: usize,
    ) -> Result<Self, String> {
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
        let mut stat_buf: stat = unsafe { std::mem::zeroed() };
        if unsafe { fstat(fd, &mut stat_buf) } != 0 {
            let err = io::Error::last_os_error();
            unsafe {
                close(fd);
            }
            return Err(format!("fstat failed: {err}"));
        }
        if stat_buf.st_size < 0 || (stat_buf.st_size as u128) < (len.get() as u128) {
            unsafe {
                close(fd);
            }
            return Err(format!(
                "shared memory segment length {} is smaller than expected {}",
                stat_buf.st_size,
                len.get()
            ));
        }
        let mapped = map_fd_with_optional_mirror(fd, len.get(), payload_offset, mirror_len);
        unsafe {
            close(fd);
        }
        mapped.map(|(ptr, mapped_len, mirrored)| Self {
            name,
            ptr,
            len,
            mapped_len,
            mirrored,
            owner_pid: None,
        })
    }

    #[inline(always)]
    pub fn name(&self) -> &str {
        self.name
            .to_str()
            .expect("generated shared memory name is valid utf-8")
    }

    #[inline(always)]
    pub fn base_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    #[inline(always)]
    pub fn is_mirrored(&self) -> bool {
        self.mirrored
    }

    #[allow(dead_code)]
    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len.get()
    }

    #[cfg(test)]
    pub unsafe fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len.get()) }
    }

    #[cfg(test)]
    pub unsafe fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len.get()) }
    }
}

#[cfg(any(miri, loom))]
impl Drop for SharedMemory {
    fn drop(&mut self) {
        if let Some(pid) = self.owner_pid {
            if pid == 1 {
                if let Ok(name_str) = self.name.to_str() {
                    sim_shm::unlink(name_str);
                }
            }
        }
    }
}

#[cfg(not(any(miri, loom)))]
impl Drop for SharedMemory {
    fn drop(&mut self) {
        unsafe {
            let _ = munmap(self.ptr.as_ptr() as *mut c_void, self.mapped_len.get());
            if let Some(pid) = self.owner_pid {
                if (getpid() as u32) == pid {
                    let _ = shm_unlink(self.name.as_ptr());
                }
            }
        }
    }
}

#[cfg(not(any(miri, loom)))]
#[inline]
fn mmap_populate_flag(len: usize) -> libc::c_int {
    #[cfg(target_os = "linux")]
    {
        if len <= PREFAULT_MAX_BYTES {
            return libc::MAP_POPULATE;
        }
    }
    let _ = len;
    0
}

#[cfg(not(any(miri, loom)))]
#[inline]
fn prefault_writable(base: *mut u8, len: usize) {
    if len <= PREFAULT_MAX_BYTES {
        #[cfg(test)]
        crate::test_hooks::record_writable_prefault();
        let step = os_page_size();
        let mut offset = 0usize;
        while offset < len {
            unsafe {
                let byte_atomic = &*(base.add(offset) as *const AtomicU8);
                byte_atomic.fetch_or(0, Ordering::Relaxed);
            }
            offset = offset.saturating_add(step);
        }
    }
}

#[cfg(not(any(miri, loom)))]
fn map_fd_with_optional_mirror(
    fd: i32,
    len: usize,
    payload_offset: usize,
    mirror_len: usize,
) -> Result<(NonNull<u8>, NonZeroUsize, bool), String> {
    if mirror_len > 0 {
        if let Some(total_virtual) = len.checked_add(mirror_len).and_then(NonZeroUsize::new) {
            if let Ok(ptr) =
                try_map_mirrored(fd, len, payload_offset, mirror_len, total_virtual.get())
            {
                return Ok((ptr, total_virtual, true));
            }
        }
    }

    let ptr = map_fd_single(fd, len)?;
    let mapped_len = NonZeroUsize::new(len).expect("len already checked non-zero");
    Ok((ptr, mapped_len, false))
}

#[cfg(not(any(miri, loom)))]
fn try_map_mirrored(
    fd: i32,
    len: usize,
    payload_offset: usize,
    mirror_len: usize,
    total_virtual: usize,
) -> Result<NonNull<u8>, ()> {
    let page_size = os_page_size();
    if !payload_offset.is_multiple_of(page_size)
        || !mirror_len.is_multiple_of(page_size)
        || !len.is_multiple_of(page_size)
    {
        return Err(());
    }

    let reserved = unsafe {
        mmap(
            std::ptr::null_mut(),
            total_virtual,
            PROT_NONE,
            MAP_PRIVATE | MAP_ANON,
            -1,
            0,
        )
    };
    if reserved == MAP_FAILED || reserved.is_null() {
        return Err(());
    }

    let populate = mmap_populate_flag(len);
    let first = unsafe {
        mmap(
            reserved,
            len,
            PROT_READ | PROT_WRITE,
            MAP_SHARED | MAP_FIXED | populate,
            fd,
            0,
        )
    };
    if first == MAP_FAILED || first != reserved {
        unsafe {
            let _ = munmap(reserved, total_virtual);
        }
        return Err(());
    }

    let mirror_target = unsafe { (reserved as *mut u8).add(len) as *mut c_void };
    let second = unsafe {
        mmap(
            mirror_target,
            mirror_len,
            PROT_READ | PROT_WRITE,
            MAP_SHARED | MAP_FIXED,
            fd,
            payload_offset as off_t,
        )
    };
    if second == MAP_FAILED || second != mirror_target {
        unsafe {
            let _ = munmap(reserved, total_virtual);
        }
        return Err(());
    }

    NonNull::new(reserved as *mut u8).ok_or(())
}

#[cfg(not(any(miri, loom)))]
fn map_fd_single(fd: i32, len: usize) -> Result<NonNull<u8>, String> {
    let populate = mmap_populate_flag(len);
    let ptr = unsafe {
        mmap(
            std::ptr::null_mut(),
            len,
            PROT_READ | PROT_WRITE,
            MAP_SHARED | populate,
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

#[cfg(not(any(miri, loom)))]
fn create_unique_shm_fd() -> Result<(CString, i32), String> {
    for _ in 0..16 {
        let name = unique_name()?;
        let fd = unsafe { shm_open(name.as_ptr(), O_CREAT | O_EXCL | O_RDWR, 0o600) };
        if fd >= 0 {
            return Ok((name, fd));
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(EEXIST) {
            continue;
        }
        return Err(format!("shm_open create failed: {err}"));
    }
    Err("shm_open create failed: exhausted unique name retries".to_string())
}

#[cfg(any(miri, loom))]
fn unique_name() -> Result<CString, String> {
    let counter = NAME_COUNTER.fetch_add(1, Ordering::Relaxed);
    CString::new(format!("/fmp_sim_{counter:08x}"))
        .map_err(|_| "generated shared memory name contains nul byte".to_string())
}

#[cfg(not(any(miri, loom)))]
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
    use super::*;

    #[test]
    fn create_map_write_and_reopen_shared_memory() {
        let mut region = SharedMemory::create(4096).expect("create shared memory");
        let name = region.name().to_string();
        unsafe {
            region.as_mut_slice()[0..4].copy_from_slice(b"fast");
        }

        let reopened = SharedMemory::open(&name, 4096).expect("open shared memory");
        unsafe {
            assert_eq!(&reopened.as_slice()[0..4], b"fast");
        }
    }

    #[cfg(not(any(miri, loom)))]
    #[test]
    fn mirrored_payload_mapping_aliases_wraparound_region() {
        let page = os_page_size();
        let payload_offset = page;
        let payload_len = page;
        let total_len = payload_offset + payload_len;
        let region =
            SharedMemory::create_ring(total_len, payload_offset, payload_len).expect("mirrored");
        assert!(region.is_mirrored());
        let base = region.base_ptr();
        unsafe {
            *base.add(payload_offset + 19) = 0xAB;
            assert_eq!(*base.add(total_len + 19), 0xAB);
            *base.add(total_len + 42) = 0x5C;
            assert_eq!(*base.add(payload_offset + 42), 0x5C);
        }

        let reopened =
            SharedMemory::open_ring(region.name(), total_len, payload_offset, payload_len)
                .expect("reopen mirrored");
        assert!(reopened.is_mirrored());
        unsafe {
            assert_eq!(*reopened.base_ptr().add(total_len + 19), 0xAB);
            assert_eq!(*reopened.base_ptr().add(payload_offset + 42), 0x5C);
        }
    }

    #[test]
    fn rejects_zero_length_region() {
        let err = SharedMemory::create(0).expect_err("zero-length region must fail");
        assert!(err.contains("length must be greater than 0"));
    }

    #[test]
    fn open_ring_rejects_undersized_segment() {
        let page = os_page_size();
        let region = SharedMemory::create(page).expect("create shared memory");
        let err = SharedMemory::open_ring(region.name(), page * 2, 0, 0)
            .expect_err("undersized shared memory must be rejected");
        assert!(err.contains("smaller than expected"));
    }
}
