use crate::layout::{Header, PaddedAtomicU64, CACHE_LINE, MAGIC, VERSION};
#[cfg(test)]
use crate::ring::TryGet;
use crate::ring::{TryGetMany, TryPut, TryPutMany};
use crate::shared_memory::SharedMemory;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

struct FixedLayout {
    capacity: usize,
    record_size: usize,
    payload_offset: usize,
    total_len: usize,
}

pub struct FixedSpscRing {
    memory: SharedMemory,
    layout: FixedLayout,
    enqueue_pos: AtomicU64,
    dequeue_pos: AtomicU64,
    cached_enqueue_pos: AtomicU64,
    cached_dequeue_pos: AtomicU64,
    #[cfg(test)]
    enqueue_refresh_count: AtomicU64,
    #[cfg(test)]
    dequeue_refresh_count: AtomicU64,
}

pub enum FixedSpscTryGetClaim<'a> {
    Loaded(FixedSpscClaimedRecord<'a>),
    Empty,
    Closed,
}

pub enum FixedSpscTryGetManyClaim<'a> {
    Loaded(FixedSpscClaimedRecords<'a>),
    Empty,
    Closed,
}

pub struct FixedSpscClaimedRecord<'a> {
    ring: &'a FixedSpscRing,
    index: usize,
    pos: u64,
    released: bool,
}

pub struct FixedSpscClaimedRecords<'a> {
    ring: &'a FixedSpscRing,
    pos: u64,
    count: usize,
    released: bool,
}

unsafe impl Send for FixedSpscRing {}
unsafe impl Sync for FixedSpscRing {}

impl FixedSpscRing {
    pub fn create(capacity: usize, record_size: usize) -> Result<Self, String> {
        let layout = FixedLayout::new(capacity, record_size)?;
        let memory = SharedMemory::create(layout.total_len)?;
        unsafe {
            initialize_region(memory.as_mut_slice().as_mut_ptr(), &layout);
        }
        Ok(Self {
            memory,
            layout,
            enqueue_pos: AtomicU64::new(0),
            dequeue_pos: AtomicU64::new(0),
            cached_enqueue_pos: AtomicU64::new(0),
            cached_dequeue_pos: AtomicU64::new(0),
            #[cfg(test)]
            enqueue_refresh_count: AtomicU64::new(0),
            #[cfg(test)]
            dequeue_refresh_count: AtomicU64::new(0),
        })
    }

    pub fn open(name: &str, capacity: usize, record_size: usize) -> Result<Self, String> {
        let layout = FixedLayout::new(capacity, record_size)?;
        let memory = SharedMemory::open(name, layout.total_len)?;
        let (enqueue_pos, dequeue_pos) = unsafe {
            let header = &*header_ptr(memory.as_mut_slice().as_mut_ptr());
            validate_header(header, &layout)?;
            (
                header.enqueue_pos.value.load(Ordering::Acquire),
                header.dequeue_pos.value.load(Ordering::Acquire),
            )
        };
        Ok(Self {
            memory,
            layout,
            enqueue_pos: AtomicU64::new(enqueue_pos),
            dequeue_pos: AtomicU64::new(dequeue_pos),
            cached_enqueue_pos: AtomicU64::new(enqueue_pos),
            cached_dequeue_pos: AtomicU64::new(dequeue_pos),
            #[cfg(test)]
            enqueue_refresh_count: AtomicU64::new(0),
            #[cfg(test)]
            dequeue_refresh_count: AtomicU64::new(0),
        })
    }

    pub fn descriptor(&self) -> (&str, usize, usize) {
        (
            self.memory.name(),
            self.layout.capacity,
            self.layout.record_size,
        )
    }

    pub fn capacity(&self) -> usize {
        self.layout.capacity
    }

    pub fn record_size(&self) -> usize {
        self.layout.record_size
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
        assert_eq!(data.len(), self.layout.record_size, "payload must be fixed");
        match unsafe { self.try_put_many_from_ptr(data.as_ptr(), 1) } {
            TryPutMany::Stored(1) => TryPut::Stored,
            TryPutMany::Stored(_) => TryPut::Full,
            TryPutMany::Full => TryPut::Full,
            TryPutMany::Closed => TryPut::Closed,
        }
    }

    pub unsafe fn try_put_many_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let available = self.available_for_put(enqueue_pos);
            if available == 0 {
                return TryPutMany::Full;
            }
            let claim_count = max_messages.min(available).min(self.layout.capacity);

            copy_records_into_ring(self.base(), &self.layout, enqueue_pos, source, claim_count);

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_from_ptr_array(
        &self,
        sources: *const usize,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let available = self.available_for_put(enqueue_pos);
            if available == 0 {
                return TryPutMany::Full;
            }
            let claim_count = max_messages.min(available).min(self.layout.capacity);

            copy_records_from_ptr_array(
                self.base(),
                &self.layout,
                enqueue_pos,
                sources,
                claim_count,
            );

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_repeated_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let available = self.available_for_put(enqueue_pos);
            if available == 0 {
                return TryPutMany::Full;
            }
            let claim_count = max_messages.min(available).min(self.layout.capacity);

            copy_repeated_record_into_ring(
                self.base(),
                &self.layout,
                enqueue_pos,
                source,
                claim_count,
            );

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    #[cfg(test)]
    pub fn try_get(&self) -> TryGet {
        let claim = match self.try_claim_get() {
            FixedSpscTryGetClaim::Loaded(claim) => claim,
            FixedSpscTryGetClaim::Empty => return TryGet::Empty,
            FixedSpscTryGetClaim::Closed => return TryGet::Closed,
        };
        let mut out = vec![0_u8; self.layout.record_size];
        out.copy_from_slice(claim.as_slice());
        drop(claim);
        TryGet::Loaded(out)
    }

    pub fn try_claim_get(&self) -> FixedSpscTryGetClaim<'_> {
        if self.is_closed() {
            return FixedSpscTryGetClaim::Closed;
        }
        let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
        if self.available_for_get(dequeue_pos) == 0 {
            return FixedSpscTryGetClaim::Empty;
        }
        let index = (dequeue_pos % self.layout.capacity as u64) as usize;
        FixedSpscTryGetClaim::Loaded(FixedSpscClaimedRecord {
            ring: self,
            index,
            pos: dequeue_pos,
            released: false,
        })
    }

    pub fn try_claim_get_many(&self, max_messages: usize) -> FixedSpscTryGetManyClaim<'_> {
        if max_messages == 0 {
            return FixedSpscTryGetManyClaim::Loaded(FixedSpscClaimedRecords {
                ring: self,
                pos: self.dequeue_pos.load(Ordering::Relaxed),
                count: 0,
                released: false,
            });
        }
        if self.is_closed() {
            return FixedSpscTryGetManyClaim::Closed;
        }
        let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
        let available = self.available_for_get(dequeue_pos);
        if available == 0 {
            return FixedSpscTryGetManyClaim::Empty;
        }
        FixedSpscTryGetManyClaim::Loaded(FixedSpscClaimedRecords {
            ring: self,
            pos: dequeue_pos,
            count: max_messages.min(available).min(self.layout.capacity),
            released: false,
        })
    }

    pub unsafe fn try_get_many_into_ptr(&self, target: *mut u8, max_messages: usize) -> TryGetMany {
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        if self.is_closed() {
            return TryGetMany::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let available = self.available_for_get(dequeue_pos);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let claim_count = max_messages.min(available).min(self.layout.capacity);

            copy_records_from_ring(self.base(), &self.layout, dequeue_pos, target, claim_count);

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetMany::Loaded(claim_count)
        }
    }

    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base()) }
    }

    fn base(&self) -> *mut u8 {
        unsafe { self.memory.as_mut_slice().as_mut_ptr() }
    }

    fn available_for_put(&self, enqueue_pos: u64) -> usize {
        let capacity = self.layout.capacity as u64;
        let cached_dequeue_pos = self.cached_dequeue_pos.load(Ordering::Relaxed);
        let mut used = enqueue_pos.saturating_sub(cached_dequeue_pos);
        if used >= capacity {
            let refreshed_dequeue_pos = self.refresh_cached_dequeue_pos();
            used = enqueue_pos.saturating_sub(refreshed_dequeue_pos);
            if used >= capacity {
                return 0;
            }
        }
        (capacity - used) as usize
    }

    fn available_for_get(&self, dequeue_pos: u64) -> usize {
        let capacity = self.layout.capacity as u64;
        let cached_enqueue_pos = self.cached_enqueue_pos.load(Ordering::Relaxed);
        let mut available = cached_enqueue_pos.saturating_sub(dequeue_pos);
        if available == 0 {
            let refreshed_enqueue_pos = self.refresh_cached_enqueue_pos();
            available = refreshed_enqueue_pos.saturating_sub(dequeue_pos);
        }
        available.min(capacity) as usize
    }

    fn refresh_cached_dequeue_pos(&self) -> u64 {
        #[cfg(test)]
        self.dequeue_refresh_count.fetch_add(1, Ordering::Relaxed);
        unsafe {
            let pos = (*self.header()).dequeue_pos.value.load(Ordering::Acquire);
            self.cached_dequeue_pos.store(pos, Ordering::Relaxed);
            pos
        }
    }

    fn refresh_cached_enqueue_pos(&self) -> u64 {
        #[cfg(test)]
        self.enqueue_refresh_count.fetch_add(1, Ordering::Relaxed);
        unsafe {
            let pos = (*self.header()).enqueue_pos.value.load(Ordering::Acquire);
            self.cached_enqueue_pos.store(pos, Ordering::Relaxed);
            pos
        }
    }

    #[cfg(test)]
    fn test_dequeue_refresh_count(&self) -> u64 {
        self.dequeue_refresh_count.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn test_enqueue_refresh_count(&self) -> u64 {
        self.enqueue_refresh_count.load(Ordering::Relaxed)
    }
}

impl FixedSpscClaimedRecord<'_> {
    pub fn as_slice(&self) -> &[u8] {
        unsafe {
            let payload = payload_ptr(self.ring.base(), &self.ring.layout, self.index);
            std::slice::from_raw_parts(payload, self.ring.layout.record_size)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        let next_pos = self.pos + 1;
        self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
        unsafe {
            (*self.ring.header())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
        }
        self.released = true;
    }
}

impl Drop for FixedSpscClaimedRecord<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

impl FixedSpscClaimedRecords<'_> {
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn as_slice(&self, offset: usize) -> &[u8] {
        assert!(offset < self.count, "claimed record offset out of range");
        let pos = self.pos + offset as u64;
        let index = (pos % self.ring.layout.capacity as u64) as usize;
        unsafe {
            let payload = payload_ptr(self.ring.base(), &self.ring.layout, index);
            std::slice::from_raw_parts(payload, self.ring.layout.record_size)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        let next_pos = self.pos + self.count as u64;
        self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
        unsafe {
            (*self.ring.header())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
        }
        self.released = true;
    }
}

impl Drop for FixedSpscClaimedRecords<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

impl FixedLayout {
    fn new(capacity: usize, record_size: usize) -> Result<Self, String> {
        if capacity == 0 {
            return Err("capacity must be greater than 0".to_string());
        }
        if capacity > u32::MAX as usize {
            return Err("capacity must fit in u32".to_string());
        }
        if record_size == 0 {
            return Err("record_size must be greater than 0".to_string());
        }
        if record_size > u32::MAX as usize {
            return Err("record_size must fit in u32".to_string());
        }
        let payload_offset = align_up(size_of::<Header>(), CACHE_LINE);
        let payload_len = checked_mul(capacity, record_size)?;
        let total_len = payload_offset
            .checked_add(payload_len)
            .ok_or_else(|| "shared memory size overflow".to_string())?;
        Ok(Self {
            capacity,
            record_size,
            payload_offset,
            total_len,
        })
    }
}

unsafe fn initialize_region(base: *mut u8, layout: &FixedLayout) {
    unsafe {
        header_ptr(base).write(Header {
            magic: MAGIC,
            version: VERSION,
            capacity: layout.capacity as u32,
            slot_size: layout.record_size as u32,
            flags: 1,
            enqueue_pos: PaddedAtomicU64 {
                value: AtomicU64::new(0),
                pad: [0; 56],
            },
            dequeue_pos: PaddedAtomicU64 {
                value: AtomicU64::new(0),
                pad: [0; 56],
            },
            closed: AtomicU8::new(0),
            reserved: [0; 63],
        });
    }
}

unsafe fn validate_header(header: &Header, layout: &FixedLayout) -> Result<(), String> {
    if header.magic != MAGIC {
        return Err("shared memory magic mismatch".to_string());
    }
    if header.version != VERSION {
        return Err("shared memory version mismatch".to_string());
    }
    if header.capacity as usize != layout.capacity {
        return Err("shared memory capacity mismatch".to_string());
    }
    if header.slot_size as usize != layout.record_size {
        return Err("shared memory record_size mismatch".to_string());
    }
    Ok(())
}

unsafe fn header_ptr(base: *mut u8) -> *mut Header {
    base as *mut Header
}

unsafe fn payload_ptr(base: *mut u8, layout: &FixedLayout, index: usize) -> *mut u8 {
    unsafe { base.add(layout.payload_offset + index * layout.record_size) }
}

unsafe fn copy_records_into_ring(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    if layout.record_size == 0 || count == 0 {
        return;
    }
    unsafe {
        let start_index = (start_pos % layout.capacity as u64) as usize;
        let first_count = count.min(layout.capacity - start_index);
        let first_bytes = first_count * layout.record_size;
        std::ptr::copy_nonoverlapping(source, payload_ptr(base, layout, start_index), first_bytes);
        let second_count = count - first_count;
        if second_count > 0 {
            std::ptr::copy_nonoverlapping(
                source.add(first_bytes),
                payload_ptr(base, layout, 0),
                second_count * layout.record_size,
            );
        }
    }
}

unsafe fn copy_records_from_ptr_array(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    sources: *const usize,
    count: usize,
) {
    if layout.record_size == 0 || count == 0 {
        return;
    }
    unsafe {
        for offset in 0..count {
            let index = ((start_pos + offset as u64) % layout.capacity as u64) as usize;
            let source = sources.add(offset).read() as *const u8;
            std::ptr::copy_nonoverlapping(
                source,
                payload_ptr(base, layout, index),
                layout.record_size,
            );
        }
    }
}

unsafe fn copy_repeated_record_into_ring(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    if layout.record_size == 0 || count == 0 {
        return;
    }
    unsafe {
        let start_index = (start_pos % layout.capacity as u64) as usize;
        let first_count = count.min(layout.capacity - start_index);
        fill_repeated_records(
            payload_ptr(base, layout, start_index),
            source,
            layout.record_size,
            first_count,
        );
        let second_count = count - first_count;
        if second_count > 0 {
            fill_repeated_records(
                payload_ptr(base, layout, 0),
                source,
                layout.record_size,
                second_count,
            );
        }
    }
}

unsafe fn fill_repeated_records(
    target: *mut u8,
    source: *const u8,
    record_size: usize,
    count: usize,
) {
    if record_size == 0 || count == 0 {
        return;
    }
    unsafe {
        std::ptr::copy_nonoverlapping(source, target, record_size);
        let mut filled = 1;
        while filled < count {
            let copy_records = filled.min(count - filled);
            let copy_bytes = copy_records * record_size;
            std::ptr::copy_nonoverlapping(target, target.add(filled * record_size), copy_bytes);
            filled += copy_records;
        }
    }
}

unsafe fn copy_records_from_ring(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    target: *mut u8,
    count: usize,
) {
    if layout.record_size == 0 || count == 0 {
        return;
    }
    unsafe {
        let start_index = (start_pos % layout.capacity as u64) as usize;
        let first_count = count.min(layout.capacity - start_index);
        let first_bytes = first_count * layout.record_size;
        std::ptr::copy_nonoverlapping(payload_ptr(base, layout, start_index), target, first_bytes);
        let second_count = count - first_count;
        if second_count > 0 {
            std::ptr::copy_nonoverlapping(
                payload_ptr(base, layout, 0),
                target.add(first_bytes),
                second_count * layout.record_size,
            );
        }
    }
}

fn align_up(value: usize, align: usize) -> usize {
    (value + align - 1) & !(align - 1)
}

fn checked_mul(left: usize, right: usize) -> Result<usize, String> {
    left.checked_mul(right)
        .ok_or_else(|| "shared memory size overflow".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_spsc_ring_wraparound_preserves_fifo_order() {
        let ring = FixedSpscRing::create(2, 4).expect("ring");
        assert!(matches!(ring.try_put(b"aaaa"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"bbbb"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"cccc"), TryPut::Full));

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"aaaa"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        assert!(matches!(ring.try_put(b"cccc"), TryPut::Stored));
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"bbbb"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"cccc"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn fixed_spsc_bulk_paths_copy_contiguous_records() {
        let ring = FixedSpscRing::create(4, 2).expect("ring");
        let packed = *b"aabbcc";
        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 3) },
            TryPutMany::Stored(3)
        ));

        let mut buffer = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_into_ptr(buffer.as_mut_ptr(), 2) },
            TryGetMany::Loaded(2)
        ));
        assert_eq!(&buffer, b"aabb");

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"cc"),
            TryGet::Empty => panic!("expected remaining message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn fixed_spsc_repeated_put_publishes_identical_records() {
        let ring = FixedSpscRing::create(4, 2).expect("ring");
        let record = *b"xy";

        assert!(matches!(
            unsafe { ring.try_put_many_repeated_from_ptr(record.as_ptr(), 3) },
            TryPutMany::Stored(3)
        ));

        let mut buffer = [0_u8; 6];
        let loaded = unsafe { ring.try_get_many_into_ptr(buffer.as_mut_ptr(), 3) };
        assert!(matches!(loaded, TryGetMany::Loaded(3)));
        assert_eq!(&buffer, b"xyxyxy");
    }

    #[test]
    fn fixed_spsc_claimed_get_holds_record_until_released() {
        let ring = FixedSpscRing::create(1, 4).expect("ring");
        assert!(matches!(ring.try_put(b"aaaa"), TryPut::Stored));

        let claim = match ring.try_claim_get() {
            FixedSpscTryGetClaim::Loaded(claim) => claim,
            FixedSpscTryGetClaim::Empty => panic!("expected message"),
            FixedSpscTryGetClaim::Closed => panic!("queue should be open"),
        };
        assert_eq!(claim.as_slice(), b"aaaa");
        assert!(matches!(ring.try_put(b"bbbb"), TryPut::Full));

        drop(claim);
        assert!(matches!(ring.try_put(b"bbbb"), TryPut::Stored));
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"bbbb"),
            TryGet::Empty => panic!("expected replacement message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn fixed_spsc_put_refreshes_consumer_cursor_only_when_locally_full() {
        let ring = FixedSpscRing::create(2, 4).expect("ring");
        assert_eq!(ring.test_dequeue_refresh_count(), 0);

        assert!(matches!(ring.try_put(b"aaaa"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"bbbb"), TryPut::Stored));
        assert_eq!(ring.test_dequeue_refresh_count(), 0);

        assert!(matches!(ring.try_put(b"cccc"), TryPut::Full));
        assert_eq!(ring.test_dequeue_refresh_count(), 1);

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"aaaa"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }

        assert!(matches!(ring.try_put(b"cccc"), TryPut::Stored));
        assert_eq!(ring.test_dequeue_refresh_count(), 2);
    }

    #[test]
    fn fixed_spsc_get_refreshes_producer_cursor_only_when_locally_empty() {
        let ring = FixedSpscRing::create(2, 4).expect("ring");

        assert!(matches!(ring.try_claim_get(), FixedSpscTryGetClaim::Empty));
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        assert!(matches!(ring.try_put(b"aaaa"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"bbbb"), TryPut::Stored));

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"aaaa"),
            TryGet::Empty => panic!("expected first message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        assert_eq!(ring.test_enqueue_refresh_count(), 2);

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"bbbb"),
            TryGet::Empty => panic!("expected second message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        assert_eq!(ring.test_enqueue_refresh_count(), 2);

        assert!(matches!(ring.try_claim_get(), FixedSpscTryGetClaim::Empty));
        assert_eq!(ring.test_enqueue_refresh_count(), 3);
    }

    #[test]
    fn fixed_spsc_put_many_from_ptr_array_publishes_batch_once() {
        let ring = FixedSpscRing::create(4, 2).expect("ring");
        let first = *b"aa";
        let second = *b"bb";
        let third = *b"cc";
        let sources = [
            first.as_ptr() as usize,
            second.as_ptr() as usize,
            third.as_ptr() as usize,
        ];

        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr_array(sources.as_ptr(), sources.len()) },
            TryPutMany::Stored(3)
        ));
        assert_eq!(ring.qsize(), 3);
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"aa"),
            TryGet::Empty => panic!("expected first message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"bb"),
            TryGet::Empty => panic!("expected second message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"cc"),
            TryGet::Empty => panic!("expected third message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn fixed_spsc_claimed_get_many_releases_records_together() {
        let ring = FixedSpscRing::create(3, 2).expect("ring");
        let packed = *b"aabbcc";
        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 3) },
            TryPutMany::Stored(3)
        ));

        let claim = match ring.try_claim_get_many(2) {
            FixedSpscTryGetManyClaim::Loaded(claim) => claim,
            FixedSpscTryGetManyClaim::Empty => panic!("expected messages"),
            FixedSpscTryGetManyClaim::Closed => panic!("queue should be open"),
        };
        assert_eq!(claim.len(), 2);
        assert_eq!(claim.as_slice(0), b"aa");
        assert_eq!(claim.as_slice(1), b"bb");
        assert!(matches!(ring.try_put(b"dd"), TryPut::Full));

        drop(claim);
        assert!(matches!(ring.try_put(b"dd"), TryPut::Stored));
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"cc"),
            TryGet::Empty => panic!("expected remaining message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"dd"),
            TryGet::Empty => panic!("expected replacement message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }
}
