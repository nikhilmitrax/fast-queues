#[cfg(not(any(miri, loom)))]
use crate::sync::AtomicUsize;
use crate::sync::{AtomicU32, AtomicU64, Ordering};
#[cfg(not(loom))]
use std::mem::offset_of;
use std::mem::{align_of, size_of};

pub const MAGIC: u64 = 0x4641_5354_4d50_5132; // "FASTMPQ2"
pub const VERSION: u32 = 2;

/// 128-byte cache-line padding isolates both Apple Silicon 128-byte coherence
/// granules and x86-64 128-byte L2 spatial-prefetcher cache-line pairs.
pub const CACHE_LINE: usize = 128;

pub const FLAG_MPMC_VAR: u32 = 0;
pub const FLAG_SPSC_FIXED: u32 = 1;
pub const FLAG_SPSC_VAR: u32 = 2;
pub const FLAG_MPMC_FIXED: u32 = 3;

#[repr(C, align(128))]
pub struct PaddedAtomicU64 {
    pub value: AtomicU64,
    pub pad: [u8; 120],
}

macro_rules! padded_atomic_u64_init {
    ($val:expr) => {
        Self {
            value: AtomicU64::new($val),
            pad: [0; 120],
        }
    };
}

impl PaddedAtomicU64 {
    #[cfg(not(loom))]
    #[inline(always)]
    pub const fn new(val: u64) -> Self {
        padded_atomic_u64_init!(val)
    }

    #[cfg(loom)]
    #[inline(always)]
    pub fn new(val: u64) -> Self {
        padded_atomic_u64_init!(val)
    }
}

#[repr(C, align(128))]
pub struct Header {
    // Cache line 0 (0..128): read-mostly metadata, close flag, and park/wake words.
    // Never modified during active non-blocking / spin-satisfied streaming.
    pub magic: u64,
    pub version: u32,
    pub capacity: u32,
    pub slot_size: u32,
    pub flags: u32,
    pub closed: AtomicU32,
    pub producer_waiters: AtomicU32,
    pub consumer_waiters: AtomicU32,
    pub producer_wake_seq: AtomicU32,
    pub consumer_wake_seq: AtomicU32,
    pub _pad0: [u8; 84],

    // Cache line 1 (128..256): producer cursor.
    pub enqueue_pos: PaddedAtomicU64,

    // Cache line 2 (256..384): consumer cursor.
    pub dequeue_pos: PaddedAtomicU64,
}

macro_rules! header_init {
    ($capacity:expr, $slot_size:expr, $flags:expr) => {
        Self {
            magic: MAGIC,
            version: VERSION,
            capacity: $capacity,
            slot_size: $slot_size,
            flags: $flags,
            closed: AtomicU32::new(0),
            producer_waiters: AtomicU32::new(0),
            consumer_waiters: AtomicU32::new(0),
            producer_wake_seq: AtomicU32::new(0),
            consumer_wake_seq: AtomicU32::new(0),
            _pad0: [0; 84],
            enqueue_pos: PaddedAtomicU64::new(0),
            dequeue_pos: PaddedAtomicU64::new(0),
        }
    };
}

impl Header {
    #[cfg(not(loom))]
    #[inline(always)]
    pub const fn new(capacity: u32, slot_size: u32, flags: u32) -> Self {
        header_init!(capacity, slot_size, flags)
    }

    #[cfg(loom)]
    #[inline(always)]
    pub fn new(capacity: u32, slot_size: u32, flags: u32) -> Self {
        header_init!(capacity, slot_size, flags)
    }
}

#[repr(C, align(128))]
pub struct SlotMeta {
    pub sequence: AtomicU64,
    pub len: AtomicU32,
    pub reserved: [u8; 116],
}

#[cfg(not(loom))]
const _: () = {
    assert!(size_of::<PaddedAtomicU64>() == CACHE_LINE);
    assert!(align_of::<PaddedAtomicU64>() == CACHE_LINE);
    assert!(size_of::<Header>() == 3 * CACHE_LINE);
    assert!(align_of::<Header>() == CACHE_LINE);
    assert!(offset_of!(Header, enqueue_pos) == CACHE_LINE);
    assert!(offset_of!(Header, dequeue_pos) == 2 * CACHE_LINE);
    assert!(size_of::<SlotMeta>() == CACHE_LINE);
    assert!(align_of::<SlotMeta>() == CACHE_LINE);
};

#[derive(Clone, Copy, Debug)]
pub struct Layout {
    pub capacity: usize,
    pub capacity_mask: u64,
    pub slot_size: usize,
    pub flags: u32,
    pub header_offset: usize,
    pub slots_offset: usize,
    pub payload_offset: usize,
    #[allow(dead_code)]
    pub payload_len: usize,
    pub total_len: usize,
    pub mirror_len: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct SpscLayout {
    pub capacity: usize,
    pub capacity_mask: u64,
    pub slot_size: usize,
    pub lengths_offset: usize,
    pub payload_offset: usize,
    #[allow(dead_code)]
    pub payload_len: usize,
    pub total_len: usize,
    pub mirror_len: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct FixedLayout {
    pub capacity: usize,
    pub capacity_mask: u64,
    pub record_size: usize,
    pub payload_offset: usize,
    #[allow(dead_code)]
    pub payload_len: usize,
    pub total_len: usize,
    pub mirror_len: usize,
}

#[cfg(not(any(miri, loom)))]
static CACHED_PAGE_SIZE: AtomicUsize = AtomicUsize::new(0);

#[cfg(any(miri, loom))]
#[inline]
pub fn os_page_size() -> usize {
    4096
}

#[cfg(not(any(miri, loom)))]
#[inline]
pub fn os_page_size() -> usize {
    let cached = CACHED_PAGE_SIZE.load(Ordering::Relaxed);
    if cached != 0 {
        return cached;
    }
    let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    let size = if raw > 0 && (raw as usize).is_power_of_two() {
        raw as usize
    } else {
        4096
    };
    CACHED_PAGE_SIZE.store(size, Ordering::Relaxed);
    size
}

fn validate_dimensions(capacity: usize, size: usize, size_name: &str) -> Result<(), String> {
    if capacity == 0 {
        return Err("capacity must be greater than 0".to_string());
    }
    if capacity > u32::MAX as usize {
        return Err("capacity must fit in u32".to_string());
    }
    if size == 0 {
        return Err(format!("{size_name} must be greater than 0"));
    }
    if size > u32::MAX as usize {
        return Err(format!("{size_name} must fit in u32"));
    }
    Ok(())
}

/// Computes `(payload_offset, payload_len, total_len, mirror_len)`.
/// When `payload_len` is an exact non-zero multiple of the OS page size, we
/// page-align `payload_offset` so `SharedMemory` can map a contiguous virtual
/// mirror right after the primary ring payload for branchless wraparound copies.
fn compute_payload_region(
    meta_end: usize,
    capacity: usize,
    slot_size: usize,
    page_size: usize,
) -> Result<(usize, usize, usize, usize), String> {
    let payload_len = checked_mul(capacity, slot_size)?;
    let can_mirror = page_size >= CACHE_LINE
        && page_size.is_power_of_two()
        && payload_len >= page_size
        && payload_len % page_size == 0;
    let payload_align = if can_mirror { page_size } else { CACHE_LINE };
    let payload_offset = align_up(meta_end, payload_align)?;
    let total_len = payload_offset
        .checked_add(payload_len)
        .ok_or_else(|| "shared memory size overflow".to_string())?;
    let mirror_len = if can_mirror { payload_len } else { 0 };
    Ok((payload_offset, payload_len, total_len, mirror_len))
}

impl Layout {
    pub fn new(capacity: usize, slot_size: usize) -> Result<Self, String> {
        Self::with_flags(capacity, slot_size, FLAG_MPMC_VAR, "slot_size")
    }

    pub fn new_fixed(capacity: usize, record_size: usize) -> Result<Self, String> {
        Self::with_flags(capacity, record_size, FLAG_MPMC_FIXED, "record_size")
    }

    fn with_flags(
        capacity: usize,
        slot_size: usize,
        flags: u32,
        size_name: &str,
    ) -> Result<Self, String> {
        validate_dimensions(capacity, slot_size, size_name)?;
        if capacity < 2 {
            return Err("MPMC capacity must be at least 2".to_string());
        }
        let header_offset = 0;
        let slots_offset = align_up(size_of::<Header>(), align_of::<SlotMeta>())?;
        let slots_len = checked_mul(capacity, size_of::<SlotMeta>())?;
        let meta_end = slots_offset
            .checked_add(slots_len)
            .ok_or_else(|| "shared memory size overflow".to_string())?;
        let (payload_offset, payload_len, total_len, mirror_len) =
            compute_payload_region(meta_end, capacity, slot_size, os_page_size())?;
        Ok(Self {
            capacity,
            capacity_mask: power_of_two_capacity_mask(capacity as u64),
            slot_size,
            flags,
            header_offset,
            slots_offset,
            payload_offset,
            payload_len,
            total_len,
            mirror_len,
        })
    }
}

impl SpscLayout {
    pub fn new(capacity: usize, slot_size: usize) -> Result<Self, String> {
        validate_dimensions(capacity, slot_size, "slot_size")?;
        let lengths_offset = align_up(size_of::<Header>(), CACHE_LINE)?;
        let lengths_len = checked_mul(capacity, size_of::<u32>())?;
        let meta_end = lengths_offset
            .checked_add(lengths_len)
            .ok_or_else(|| "shared memory size overflow".to_string())?;
        let (payload_offset, payload_len, total_len, mirror_len) =
            compute_payload_region(meta_end, capacity, slot_size, os_page_size())?;
        Ok(Self {
            capacity,
            capacity_mask: power_of_two_capacity_mask(capacity as u64),
            slot_size,
            lengths_offset,
            payload_offset,
            payload_len,
            total_len,
            mirror_len,
        })
    }
}

impl FixedLayout {
    pub fn new(capacity: usize, record_size: usize) -> Result<Self, String> {
        validate_dimensions(capacity, record_size, "record_size")?;
        let meta_end = size_of::<Header>();
        let (payload_offset, payload_len, total_len, mirror_len) =
            compute_payload_region(meta_end, capacity, record_size, os_page_size())?;
        Ok(Self {
            capacity,
            capacity_mask: power_of_two_capacity_mask(capacity as u64),
            record_size,
            payload_offset,
            payload_len,
            total_len,
            mirror_len,
        })
    }
}

pub unsafe fn initialize_region(base: *mut u8, layout: &Layout) {
    let header = unsafe { header_ptr(base, layout) };
    unsafe {
        header.write(Header::new(
            layout.capacity as u32,
            layout.slot_size as u32,
            layout.flags,
        ));
        for index in 0..layout.capacity {
            let slot = slot_meta_ptr(base, layout, index);
            slot.write(SlotMeta {
                sequence: AtomicU64::new(index as u64),
                len: AtomicU32::new(0),
                reserved: [0; 116],
            });
        }
    }
}

pub unsafe fn initialize_spsc_region(base: *mut u8, layout: &SpscLayout) {
    unsafe {
        (base as *mut Header).write(Header::new(
            layout.capacity as u32,
            layout.slot_size as u32,
            FLAG_SPSC_VAR,
        ));
        let lengths = base.add(layout.lengths_offset) as *mut u32;
        std::ptr::write_bytes(lengths, 0, layout.capacity);
    }
}

pub unsafe fn initialize_fixed_region(base: *mut u8, layout: &FixedLayout) {
    unsafe {
        (base as *mut Header).write(Header::new(
            layout.capacity as u32,
            layout.record_size as u32,
            FLAG_SPSC_FIXED,
        ));
    }
}

#[inline(always)]
pub unsafe fn header_ptr(base: *mut u8, layout: &Layout) -> *mut Header {
    unsafe { base.add(layout.header_offset) as *mut Header }
}

#[inline(always)]
pub unsafe fn slot_meta_ptr(base: *mut u8, layout: &Layout, index: usize) -> *mut SlotMeta {
    unsafe { (base.add(layout.slots_offset) as *mut SlotMeta).add(index) }
}

#[inline(always)]
pub fn is_closed_fast(header: &Header) -> bool {
    header.closed.load(Ordering::Relaxed) != 0
}

/// Consumer-side closed check. Must be read **before** probing for queued
/// messages: `close_header` stores `closed` with `Release` after every message the
/// closing producer published, so observing `closed == 1` here with `Acquire`
/// guarantees the subsequent availability probe sees those messages. Probing first
/// and reading `closed` afterwards lets a `put(); close()` that lands in between
/// report `Closed` while the final message is still queued.
#[inline(always)]
pub fn is_closed_acquire(header: &Header) -> bool {
    header.closed.load(Ordering::Acquire) != 0
}

pub fn validate_header_common(
    header: &Header,
    expected_capacity: usize,
    expected_slot_size: usize,
    expected_flags: u32,
    size_label: &str,
) -> Result<(), String> {
    if header.magic != MAGIC {
        return Err("shared memory magic mismatch".to_string());
    }
    if header.version != VERSION {
        return Err("shared memory version mismatch".to_string());
    }
    if header.capacity as usize != expected_capacity {
        return Err("shared memory capacity mismatch".to_string());
    }
    if header.slot_size as usize != expected_slot_size {
        return Err(format!("shared memory {size_label} mismatch"));
    }
    if header.flags != expected_flags {
        return Err("shared memory queue type mismatch".to_string());
    }
    Ok(())
}

pub fn validate_header(header: &Header, layout: &Layout) -> Result<(), String> {
    let size_label = if layout.flags == FLAG_MPMC_FIXED {
        "record_size"
    } else {
        "slot_size"
    };
    validate_header_common(
        header,
        layout.capacity,
        layout.slot_size,
        layout.flags,
        size_label,
    )
}

#[inline(always)]
pub(crate) fn power_of_two_capacity_mask(capacity: u64) -> u64 {
    if capacity > 1 && capacity.is_power_of_two() {
        capacity - 1
    } else {
        0
    }
}

#[inline(always)]
pub(crate) fn ring_index(pos: u64, capacity: u64, mask: u64) -> usize {
    if mask != 0 {
        (pos & mask) as usize
    } else {
        (pos % capacity) as usize
    }
}

#[inline(always)]
pub(crate) fn advance_ring_index(index: usize, capacity: usize) -> usize {
    let next = index + 1;
    if next == capacity {
        0
    } else {
        next
    }
}

fn align_up(value: usize, align: usize) -> Result<usize, String> {
    debug_assert!(align.is_power_of_two());
    value
        .checked_add(align - 1)
        .map(|v| v & !(align - 1))
        .ok_or_else(|| "shared memory size overflow".to_string())
}

fn checked_mul(left: usize, right: usize) -> Result<usize, String> {
    left.checked_mul(right)
        .ok_or_else(|| "shared memory size overflow".to_string())
}

#[inline(always)]
pub(crate) unsafe fn fill_fixed_u64_lengths(lengths_ptr: *mut u64, count: usize, value: u64) {
    if count == 0 {
        return;
    }
    unsafe {
        if (lengths_ptr as usize).is_multiple_of(align_of::<u64>()) {
            std::slice::from_raw_parts_mut(lengths_ptr, count).fill(value);
        } else {
            for index in 0..count {
                std::ptr::write_unaligned(lengths_ptr.add(index), value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(loom))]
    #[test]
    fn header_cache_lines_are_strictly_isolated() {
        assert_eq!(size_of::<Header>(), 384);
        assert_eq!(offset_of!(Header, closed), 24);
        assert_eq!(offset_of!(Header, enqueue_pos), 128);
        assert_eq!(offset_of!(Header, dequeue_pos), 256);
        assert_eq!(size_of::<SlotMeta>(), 128);
    }

    #[test]
    fn layout_computes_mirror_for_page_multiple_payloads() {
        let page = os_page_size();
        let cap = (page / 64).max(4);
        let layout = Layout::new(cap, 64).expect("layout");
        assert_eq!(layout.payload_len, cap * 64);
        assert_eq!(layout.mirror_len, layout.payload_len);
        assert_eq!(layout.payload_offset % page, 0);

        let small = Layout::new(2, 16).expect("small layout");
        assert_eq!(small.mirror_len, 0);
        assert_eq!(small.payload_offset % CACHE_LINE, 0);
    }

    #[test]
    fn spsc_and_fixed_layouts_are_compact() {
        let spsc = SpscLayout::new(4096, 64).expect("spsc layout");
        let mpmc = Layout::new(4096, 64).expect("mpmc layout");
        assert!(spsc.payload_offset < mpmc.payload_offset);

        let fixed = FixedLayout::new(4096, 64).expect("fixed layout");
        assert!(fixed.payload_offset <= spsc.payload_offset);
    }

    #[test]
    fn ring_index_uses_power_of_two_mask_and_preserves_modulo_semantics() {
        let mask = power_of_two_capacity_mask(8);
        assert_eq!(mask, 7);
        assert_eq!(ring_index(0, 8, mask), 0);
        assert_eq!(ring_index(7, 8, mask), 7);
        assert_eq!(ring_index(8, 8, mask), 0);
        assert_eq!(ring_index(15, 8, mask), 7);

        let no_mask = power_of_two_capacity_mask(6);
        assert_eq!(no_mask, 0);
        assert_eq!(ring_index(0, 6, no_mask), 0);
        assert_eq!(ring_index(5, 6, no_mask), 5);
        assert_eq!(ring_index(6, 6, no_mask), 0);
        assert_eq!(ring_index(13, 6, no_mask), 1);

        let capacity_one_mask = power_of_two_capacity_mask(1);
        assert_eq!(capacity_one_mask, 0);
        assert_eq!(ring_index(13, 1, capacity_one_mask), 0);
    }
}
