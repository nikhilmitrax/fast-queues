use crate::layout::{
    advance_ring_index, power_of_two_capacity_mask, ring_index, Header, PaddedAtomicU64,
    CACHE_LINE, MAGIC, VERSION,
};
#[cfg(test)]
use crate::ring::TryGet;
use crate::ring::{TryGetFixedInto, TryGetManyFixedInto, TryPut, TryPutMany};
use crate::shared_memory::SharedMemory;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

struct FixedLayout {
    capacity: usize,
    capacity_mask: u64,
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

#[derive(Clone, Copy)]
struct FixedSpscClaimPointers {
    header: usize,
    payload_base: usize,
    record_size: usize,
    capacity: u64,
    capacity_mask: u64,
}

impl FixedSpscClaimPointers {
    #[inline(always)]
    fn payload_base_ptr(self) -> *mut u8 {
        self.payload_base as *mut u8
    }

    #[inline(always)]
    fn header_ptr(self) -> *mut Header {
        self.header as *mut Header
    }
}

pub struct FixedSpscClaimedRecord<'a> {
    ring: &'a FixedSpscRing,
    ptrs: FixedSpscClaimPointers,
    index: usize,
    pos: u64,
    released: bool,
}

pub struct FixedSpscClaimedRecords<'a> {
    ring: &'a FixedSpscRing,
    ptrs: FixedSpscClaimPointers,
    pos: u64,
    count: usize,
    released: bool,
}

unsafe impl Send for FixedSpscRing {}
unsafe impl Sync for FixedSpscRing {}

#[inline(always)]
fn requested_batch_size(requested: usize, capacity: u64) -> u64 {
    debug_assert!((requested as u64) <= capacity);
    requested as u64
}

#[inline(always)]
fn put_availability_needs_refresh(used: u64, capacity: u64, requested: usize) -> bool {
    let desired = requested_batch_size(requested, capacity);
    used >= capacity || capacity.saturating_sub(used) < desired
}

#[inline(always)]
fn get_availability_needs_refresh(available: u64, capacity: u64, requested: usize) -> bool {
    let desired = requested_batch_size(requested, capacity);
    available < desired
}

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

    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.layout.capacity
    }

    #[inline(always)]
    pub fn record_size(&self) -> usize {
        self.layout.record_size
    }

    pub fn close(&self) {
        unsafe {
            (*self.header()).closed.store(1, Ordering::Release);
        }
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
        unsafe { self.try_put_from_ptr(data.as_ptr()) }
    }

    pub unsafe fn try_put_from_ptr(&self, source: *const u8) -> TryPut {
        let base = self.base();
        let header = unsafe { header_ptr(base) };
        if is_closed_header(header) {
            return TryPut::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            if self.available_for_put(header, enqueue_pos, 1, capacity, capacity_usize) == 0 {
                return TryPut::Full;
            }
            let record_size = self.layout.record_size;
            let capacity_mask = self.layout.capacity_mask;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let index = ring_index(enqueue_pos, capacity, capacity_mask);
            std::ptr::copy_nonoverlapping(
                source,
                payload_base.add(index * record_size),
                record_size,
            );
            let next_pos = enqueue_pos + 1;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPut::Stored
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
        unsafe { self.try_put_many_from_ptr_nonempty(source, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_from_ptr_nonempty(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base) };
        if is_closed_header(header) {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryPutMany::Full;
            }
            let claim_count = available;

            copy_records_into_ring(base, &self.layout, enqueue_pos, source, claim_count);

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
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
        unsafe { self.try_put_many_from_ptr_array_nonempty(sources, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_from_ptr_array_nonempty(
        &self,
        sources: *const usize,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base) };
        if is_closed_header(header) {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryPutMany::Full;
            }
            let claim_count = available;

            copy_records_from_ptr_array(base, &self.layout, enqueue_pos, sources, claim_count);

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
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
        unsafe { self.try_put_many_repeated_from_ptr_nonempty(source, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_repeated_from_ptr_nonempty(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base) };
        if is_closed_header(header) {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryPutMany::Full;
            }
            let claim_count = available;

            copy_repeated_record_into_ring(base, &self.layout, enqueue_pos, source, claim_count);

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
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
        let ptrs = self.claim_pointers();
        if is_closed_header(ptrs.header_ptr()) {
            return FixedSpscTryGetClaim::Closed;
        }
        let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_get(ptrs.header_ptr(), dequeue_pos, 1, capacity, capacity_usize) == 0
        {
            return FixedSpscTryGetClaim::Empty;
        }
        let capacity_mask = self.layout.capacity_mask;
        let index = ring_index(dequeue_pos, capacity, capacity_mask);
        FixedSpscTryGetClaim::Loaded(FixedSpscClaimedRecord {
            ring: self,
            ptrs,
            index,
            pos: dequeue_pos,
            released: false,
        })
    }

    pub fn try_claim_get_many(&self, max_messages: usize) -> FixedSpscTryGetManyClaim<'_> {
        let ptrs = self.claim_pointers();
        if max_messages == 0 {
            return FixedSpscTryGetManyClaim::Loaded(FixedSpscClaimedRecords {
                ring: self,
                ptrs,
                pos: self.dequeue_pos.load(Ordering::Relaxed),
                count: 0,
                released: false,
            });
        }
        self.try_claim_get_many_nonempty(max_messages)
    }

    pub(crate) fn try_claim_get_many_nonempty(
        &self,
        max_messages: usize,
    ) -> FixedSpscTryGetManyClaim<'_> {
        debug_assert_ne!(max_messages, 0);
        let ptrs = self.claim_pointers();
        if is_closed_header(ptrs.header_ptr()) {
            return FixedSpscTryGetManyClaim::Closed;
        }
        let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let available = self.available_for_get(
            ptrs.header_ptr(),
            dequeue_pos,
            max_messages,
            capacity,
            capacity_usize,
        );
        if available == 0 {
            return FixedSpscTryGetManyClaim::Empty;
        }
        FixedSpscTryGetManyClaim::Loaded(FixedSpscClaimedRecords {
            ring: self,
            ptrs,
            pos: dequeue_pos,
            count: available,
            released: false,
        })
    }

    pub unsafe fn try_get_many_into_ptr(
        &self,
        target: *mut u8,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        if max_messages == 0 {
            return TryGetManyFixedInto::Loaded(0);
        }
        unsafe { self.try_get_many_into_ptr_nonempty(target, max_messages) }
    }

    pub(crate) unsafe fn try_get_many_into_ptr_nonempty(
        &self,
        target: *mut u8,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base) };
        if is_closed_header(header) {
            return TryGetManyFixedInto::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryGetManyFixedInto::Empty;
            }
            let claim_count = available;

            copy_records_from_ring(base, &self.layout, dequeue_pos, target, claim_count);

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetManyFixedInto::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_into_ptr(&self, target: *mut u8) -> TryGetFixedInto {
        let base = self.base();
        let header = unsafe { header_ptr(base) };
        if is_closed_header(header) {
            return TryGetFixedInto::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            if self.available_for_get(header, dequeue_pos, 1, capacity, capacity_usize) == 0 {
                return TryGetFixedInto::Empty;
            }
            let record_size = self.layout.record_size;
            let capacity_mask = self.layout.capacity_mask;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let index = ring_index(dequeue_pos, capacity, capacity_mask);
            std::ptr::copy_nonoverlapping(
                payload_base.add(index * record_size),
                target,
                record_size,
            );

            let next_pos = dequeue_pos + 1;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetFixedInto::Loaded(record_size)
        }
    }

    #[inline(always)]
    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base()) }
    }

    #[inline(always)]
    fn claim_pointers(&self) -> FixedSpscClaimPointers {
        let base = self.base();
        FixedSpscClaimPointers {
            header: unsafe { header_ptr(base) as usize },
            payload_base: unsafe { base.add(self.layout.payload_offset) as usize },
            record_size: self.layout.record_size,
            capacity: self.layout.capacity as u64,
            capacity_mask: self.layout.capacity_mask,
        }
    }

    #[inline(always)]
    fn base(&self) -> *mut u8 {
        unsafe { self.memory.as_mut_slice().as_mut_ptr() }
    }

    #[inline(always)]
    fn available_for_put(
        &self,
        header: *mut Header,
        enqueue_pos: u64,
        requested: usize,
        capacity: u64,
        capacity_usize: usize,
    ) -> usize {
        let cached_dequeue_pos = self.cached_dequeue_pos.load(Ordering::Relaxed);
        let mut used = enqueue_pos.saturating_sub(cached_dequeue_pos);
        let requested = requested.min(capacity_usize);
        if put_availability_needs_refresh(used, capacity, requested) {
            let refreshed_dequeue_pos = self.refresh_cached_dequeue_pos(header);
            used = enqueue_pos.saturating_sub(refreshed_dequeue_pos);
            if used >= capacity {
                return 0;
            }
        }
        ((capacity - used) as usize).min(requested)
    }

    #[inline(always)]
    fn available_for_get(
        &self,
        header: *mut Header,
        dequeue_pos: u64,
        requested: usize,
        capacity: u64,
        capacity_usize: usize,
    ) -> usize {
        let cached_enqueue_pos = self.cached_enqueue_pos.load(Ordering::Relaxed);
        let mut available = cached_enqueue_pos.saturating_sub(dequeue_pos);
        let requested = requested.min(capacity_usize);
        if get_availability_needs_refresh(available, capacity, requested) {
            let refreshed_enqueue_pos = self.refresh_cached_enqueue_pos(header);
            available = refreshed_enqueue_pos.saturating_sub(dequeue_pos);
        }
        debug_assert!(available <= capacity);
        (available as usize).min(requested)
    }

    fn refresh_cached_dequeue_pos(&self, header: *mut Header) -> u64 {
        #[cfg(test)]
        self.dequeue_refresh_count.fetch_add(1, Ordering::Relaxed);
        unsafe {
            let pos = (*header).dequeue_pos.value.load(Ordering::Acquire);
            self.cached_dequeue_pos.store(pos, Ordering::Relaxed);
            pos
        }
    }

    fn refresh_cached_enqueue_pos(&self, header: *mut Header) -> u64 {
        #[cfg(test)]
        self.enqueue_refresh_count.fetch_add(1, Ordering::Relaxed);
        unsafe {
            let pos = (*header).enqueue_pos.value.load(Ordering::Acquire);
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
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.record_size);
            std::slice::from_raw_parts(payload, self.ptrs.record_size)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        let next_pos = self.pos + 1;
        self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
        unsafe {
            (*self.ptrs.header_ptr())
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
        let index = ring_index(pos, self.ptrs.capacity, self.ptrs.capacity_mask);
        unsafe {
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(index * self.ptrs.record_size);
            std::slice::from_raw_parts(payload, self.ptrs.record_size)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        let next_pos = self.pos + self.count as u64;
        self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
        unsafe {
            (*self.ptrs.header_ptr())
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
            capacity_mask: power_of_two_capacity_mask(capacity as u64),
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

#[inline(always)]
unsafe fn header_ptr(base: *mut u8) -> *mut Header {
    base as *mut Header
}

#[inline(always)]
fn is_closed_header(header: *mut Header) -> bool {
    unsafe { (*header).closed.load(Ordering::Acquire) != 0 }
}

#[inline(always)]
unsafe fn payload_ptr(base: *mut u8, layout: &FixedLayout, index: usize) -> *mut u8 {
    unsafe { base.add(layout.payload_offset + index * layout.record_size) }
}

#[inline(always)]
unsafe fn copy_records_into_ring(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    let record_size = layout.record_size;
    let capacity_usize = layout.capacity;
    debug_assert_ne!(count, 0);
    unsafe {
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        let payload_base = base.add(payload_offset);
        let start_index = ring_index(start_pos, capacity, capacity_mask);
        let first_count = count.min(capacity_usize - start_index);
        let first_bytes = first_count * record_size;
        std::ptr::copy_nonoverlapping(
            source,
            payload_base.add(start_index * record_size),
            first_bytes,
        );
        let second_count = count - first_count;
        if second_count > 0 {
            std::ptr::copy_nonoverlapping(
                source.add(first_bytes),
                payload_base,
                second_count * record_size,
            );
        }
    }
}

#[inline(always)]
unsafe fn copy_records_from_ptr_array(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    sources: *const usize,
    count: usize,
) {
    let record_size = layout.record_size;
    debug_assert_ne!(count, 0);
    unsafe {
        let capacity_usize = layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        let payload_base = base.add(payload_offset);
        let mut sources_ptr = sources;
        let mut index = ring_index(start_pos, capacity, capacity_mask);
        let mut copied = 0;
        if count > 1 {
            let first_source = sources_ptr.read() as *const u8;
            let mut prefix_count = 1;
            while prefix_count < count
                && sources_ptr.add(prefix_count).read() as *const u8 == first_source
            {
                prefix_count += 1;
            }
            if prefix_count > 1 {
                copy_repeated_record_into_ring(base, layout, start_pos, first_source, prefix_count);
                if prefix_count == count {
                    return;
                }
                index = ring_index(start_pos + prefix_count as u64, capacity, capacity_mask);
                sources_ptr = sources_ptr.add(prefix_count);
                copied = prefix_count;
            } else {
                std::ptr::copy_nonoverlapping(
                    first_source,
                    payload_base.add(index * record_size),
                    record_size,
                );
                index = advance_ring_index(index, capacity_usize);
                sources_ptr = sources_ptr.add(1);
                copied = 1;
            }
        }
        while copied + 4 <= count {
            let source0 = sources_ptr.read() as *const u8;
            let source1 = sources_ptr.add(1).read() as *const u8;
            let source2 = sources_ptr.add(2).read() as *const u8;
            let source3 = sources_ptr.add(3).read() as *const u8;

            let target0 = payload_base.add(index * record_size);
            index = advance_ring_index(index, capacity_usize);
            let target1 = payload_base.add(index * record_size);
            index = advance_ring_index(index, capacity_usize);
            let target2 = payload_base.add(index * record_size);
            index = advance_ring_index(index, capacity_usize);
            let target3 = payload_base.add(index * record_size);
            index = advance_ring_index(index, capacity_usize);

            std::ptr::copy_nonoverlapping(source0, target0, record_size);
            std::ptr::copy_nonoverlapping(source1, target1, record_size);
            std::ptr::copy_nonoverlapping(source2, target2, record_size);
            std::ptr::copy_nonoverlapping(source3, target3, record_size);

            sources_ptr = sources_ptr.add(4);
            copied += 4;
        }
        while copied < count {
            let source = sources_ptr.read() as *const u8;
            sources_ptr = sources_ptr.add(1);
            std::ptr::copy_nonoverlapping(
                source,
                payload_base.add(index * record_size),
                record_size,
            );
            index = advance_ring_index(index, capacity_usize);
            copied += 1;
        }
    }
}

#[inline(always)]
unsafe fn copy_repeated_record_into_ring(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    let record_size = layout.record_size;
    let capacity_usize = layout.capacity;
    debug_assert_ne!(count, 0);
    unsafe {
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        let payload_base = base.add(payload_offset);
        let start_index = ring_index(start_pos, capacity, capacity_mask);
        let first_count = count.min(capacity_usize - start_index);
        fill_repeated_records(
            payload_base.add(start_index * record_size),
            source,
            record_size,
            first_count,
        );
        let second_count = count - first_count;
        if second_count > 0 {
            fill_repeated_records(payload_base, source, record_size, second_count);
        }
    }
}

#[inline(always)]
unsafe fn fill_repeated_records(
    target: *mut u8,
    source: *const u8,
    record_size: usize,
    count: usize,
) {
    debug_assert_ne!(record_size, 0);
    debug_assert_ne!(count, 0);
    unsafe {
        std::ptr::copy_nonoverlapping(source, target, record_size);
        let mut filled = 1;
        let mut target_ptr = target.add(record_size);
        while filled < count {
            let copy_records = filled.min(count - filled);
            let copy_bytes = copy_records * record_size;
            std::ptr::copy_nonoverlapping(target, target_ptr, copy_bytes);
            filled += copy_records;
            target_ptr = target_ptr.add(copy_bytes);
        }
    }
}

#[inline(always)]
unsafe fn copy_records_from_ring(
    base: *mut u8,
    layout: &FixedLayout,
    start_pos: u64,
    target: *mut u8,
    count: usize,
) {
    let record_size = layout.record_size;
    let capacity_usize = layout.capacity;
    debug_assert_ne!(count, 0);
    unsafe {
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        let payload_base = base.add(payload_offset);
        let start_index = ring_index(start_pos, capacity, capacity_mask);
        let first_count = count.min(capacity_usize - start_index);
        let first_bytes = first_count * record_size;
        std::ptr::copy_nonoverlapping(
            payload_base.add(start_index * record_size),
            target,
            first_bytes,
        );
        let second_count = count - first_count;
        if second_count > 0 {
            std::ptr::copy_nonoverlapping(
                payload_base,
                target.add(first_bytes),
                second_count * record_size,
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
    fn fixed_spsc_copy_helpers_handle_power_of_two_wraparound() {
        let layout = FixedLayout::new(4, 2).expect("layout");
        assert_eq!(layout.capacity_mask, 3);
        let mut memory = vec![0_u8; layout.total_len];
        let packed = *b"aabbcc";
        let mut out = [0_u8; 6];

        unsafe {
            copy_records_into_ring(memory.as_mut_ptr(), &layout, 3, packed.as_ptr(), 3);
        }

        assert_eq!(fixed_payload_bytes(&mut memory, &layout, 3), b"aa");
        assert_eq!(fixed_payload_bytes(&mut memory, &layout, 0), b"bb");
        assert_eq!(fixed_payload_bytes(&mut memory, &layout, 1), b"cc");

        unsafe {
            copy_records_from_ring(memory.as_mut_ptr(), &layout, 3, out.as_mut_ptr(), 3);
        }

        assert_eq!(&out, b"aabbcc");
    }

    fn fixed_payload_bytes<'a>(
        memory: &'a mut [u8],
        layout: &FixedLayout,
        index: usize,
    ) -> &'a [u8] {
        unsafe {
            let ptr = payload_ptr(memory.as_mut_ptr(), layout, index);
            std::slice::from_raw_parts(ptr, layout.record_size)
        }
    }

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
    fn fixed_spsc_ring_exposes_single_message_raw_pointer_send_path() {
        let _method: unsafe fn(&FixedSpscRing, *const u8) -> TryPut =
            FixedSpscRing::try_put_from_ptr;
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
            TryGetManyFixedInto::Loaded(2)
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
        assert!(matches!(loaded, TryGetManyFixedInto::Loaded(3)));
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
    fn fixed_spsc_put_availability_refreshes_when_cached_space_cannot_satisfy_request() {
        assert!(!put_availability_needs_refresh(2, 4, 2));
        assert!(put_availability_needs_refresh(2, 4, 3));
        assert!(put_availability_needs_refresh(4, 4, 1));
        assert!(!put_availability_needs_refresh(0, 4, 4));
    }

    #[test]
    fn fixed_spsc_get_availability_refreshes_when_cached_ready_cannot_satisfy_request() {
        assert!(!get_availability_needs_refresh(2, 4, 2));
        assert!(get_availability_needs_refresh(2, 4, 3));
        assert!(get_availability_needs_refresh(0, 4, 1));
        assert!(!get_availability_needs_refresh(4, 4, 4));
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
