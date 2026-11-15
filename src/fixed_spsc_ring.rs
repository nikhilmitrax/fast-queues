#[cfg(not(loom))]
use crate::layout::CACHE_LINE;
use crate::layout::{
    fill_fixed_u64_lengths, initialize_fixed_region, is_closed_acquire, is_closed_fast, ring_index,
    validate_header_common, FixedLayout, Header, FLAG_SPSC_FIXED,
};
use crate::ring::{
    copy_repeated_into_ring, copy_slots_from_ring, copy_slots_into_ring, TryGetFixedInto,
    TryGetManyFixedInto, TryPut, TryPutMany,
};
use crate::shared_memory::SharedMemory;
use crate::sync::{AtomicBool, AtomicU64, Ordering};
use crate::wait::{close_header, notify_consumers, notify_producers};
use std::marker::PhantomData;
#[cfg(not(loom))]
use std::mem::{align_of, size_of};

#[repr(C, align(128))]
struct PaddedSpscProducer {
    cached_dequeue_pos: AtomicU64,
    claim_active: AtomicBool,
    _pad: [u8; 119],
}

#[repr(C, align(128))]
struct PaddedSpscConsumer {
    cached_enqueue_pos: AtomicU64,
    claim_active: AtomicBool,
    _pad: [u8; 119],
}

#[cfg(not(loom))]
const _: () = {
    assert!(size_of::<PaddedSpscProducer>() == CACHE_LINE);
    assert!(align_of::<PaddedSpscProducer>() == CACHE_LINE);
    assert!(size_of::<PaddedSpscConsumer>() == CACHE_LINE);
    assert!(align_of::<PaddedSpscConsumer>() == CACHE_LINE);
};

pub struct FixedSpscRing {
    memory: SharedMemory,
    layout: FixedLayout,
    producer: PaddedSpscProducer,
    consumer: PaddedSpscConsumer,
    #[cfg(test)]
    enqueue_refresh_count: AtomicU64,
    #[cfg(test)]
    dequeue_refresh_count: AtomicU64,
}

#[cfg(test)]
#[allow(dead_code)]
pub enum FixedSpscTryPutClaim<'a> {
    Claimed(FixedSpscClaimedSlot<'a>),
    Full,
    Closed,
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
    fn header_ptr(self) -> *const Header {
        self.header as *const Header
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub struct FixedSpscClaimedSlot<'a> {
    _borrow: PhantomData<&'a FixedSpscRing>,
    ptrs: FixedSpscClaimPointers,
    index: usize,
    pos: u64,
    published: bool,
}

pub struct FixedSpscClaimedRecord<'a> {
    _borrow: PhantomData<&'a FixedSpscRing>,
    ptrs: FixedSpscClaimPointers,
    index: usize,
    pos: u64,
    released: bool,
}

pub struct FixedSpscClaimedRecords<'a> {
    _borrow: PhantomData<&'a FixedSpscRing>,
    ptrs: FixedSpscClaimPointers,
    pos: u64,
    count: usize,
    released: bool,
}

unsafe impl Send for FixedSpscRing {}
unsafe impl Sync for FixedSpscRing {}

impl FixedSpscRing {
    pub fn create(capacity: usize, record_size: usize) -> Result<Self, String> {
        let layout = FixedLayout::new(capacity, record_size)?;
        let memory =
            SharedMemory::create_ring(layout.total_len, layout.payload_offset, layout.mirror_len)?;
        unsafe {
            initialize_fixed_region(memory.base_ptr(), &layout);
        }
        Ok(Self {
            memory,
            layout,
            producer: PaddedSpscProducer {
                cached_dequeue_pos: AtomicU64::new(0),
                claim_active: AtomicBool::new(false),
                _pad: [0; 119],
            },
            consumer: PaddedSpscConsumer {
                cached_enqueue_pos: AtomicU64::new(0),
                claim_active: AtomicBool::new(false),
                _pad: [0; 119],
            },
            #[cfg(test)]
            enqueue_refresh_count: AtomicU64::new(0),
            #[cfg(test)]
            dequeue_refresh_count: AtomicU64::new(0),
        })
    }

    pub fn open(name: &str, capacity: usize, record_size: usize) -> Result<Self, String> {
        let layout = FixedLayout::new(capacity, record_size)?;
        let memory = SharedMemory::open_ring(
            name,
            layout.total_len,
            layout.payload_offset,
            layout.mirror_len,
        )?;
        let (enqueue_pos, dequeue_pos) = unsafe {
            let header = &*(memory.base_ptr() as *const Header);
            validate_header_common(
                header,
                layout.capacity,
                layout.record_size,
                FLAG_SPSC_FIXED,
                "record_size",
            )?;
            (
                header.enqueue_pos.value.load(Ordering::Acquire),
                header.dequeue_pos.value.load(Ordering::Acquire),
            )
        };
        Ok(Self {
            memory,
            layout,
            producer: PaddedSpscProducer {
                cached_dequeue_pos: AtomicU64::new(dequeue_pos),
                claim_active: AtomicBool::new(false),
                _pad: [0; 119],
            },
            consumer: PaddedSpscConsumer {
                cached_enqueue_pos: AtomicU64::new(enqueue_pos),
                claim_active: AtomicBool::new(false),
                _pad: [0; 119],
            },
            #[cfg(test)]
            enqueue_refresh_count: AtomicU64::new(0),
            #[cfg(test)]
            dequeue_refresh_count: AtomicU64::new(0),
        })
    }

    #[inline(always)]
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

    #[inline(always)]
    pub fn header(&self) -> &Header {
        unsafe { &*(self.memory.base_ptr() as *const Header) }
    }

    #[inline(always)]
    pub fn is_closed(&self) -> bool {
        is_closed_fast(self.header())
    }

    #[inline(always)]
    pub(crate) fn has_active_producer_claim(&self) -> bool {
        self.producer.claim_active.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(crate) fn has_active_consumer_claim(&self) -> bool {
        self.consumer.claim_active.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(crate) fn try_begin_producer_claim(&self) -> bool {
        self.producer
            .claim_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[inline(always)]
    pub(crate) fn end_producer_claim(&self) {
        self.producer.claim_active.store(false, Ordering::Release);
    }

    #[inline(always)]
    pub(crate) fn try_begin_consumer_claim(&self) -> bool {
        self.consumer
            .claim_active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[inline(always)]
    pub(crate) fn end_consumer_claim(&self) {
        self.consumer.claim_active.store(false, Ordering::Release);
    }

    pub fn close(&self) {
        unsafe {
            close_header(self.memory.base_ptr() as *const Header);
        }
    }

    pub fn qsize(&self) -> usize {
        let header = self.header();
        let enq = header.enqueue_pos.value.load(Ordering::Acquire);
        let deq = header.dequeue_pos.value.load(Ordering::Acquire);
        enq.saturating_sub(deq).min(self.layout.capacity as u64) as usize
    }

    #[inline]
    pub unsafe fn try_put_from_ptr(&self, source: *const u8) -> TryPut {
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        if is_closed_fast(header) {
            return TryPut::Closed;
        }
        let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_put(header, enqueue_pos, 1, capacity, capacity_usize) == 0 {
            return if is_closed_fast(header) {
                TryPut::Closed
            } else {
                TryPut::Full
            };
        }
        let record_size = self.layout.record_size;
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            let payload_base = base.add(self.layout.payload_offset);
            std::ptr::copy_nonoverlapping(
                source,
                payload_base.add(index * record_size),
                record_size,
            );
            let next_pos = enqueue_pos + 1;
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        TryPut::Stored
    }

    #[cfg(test)]
    #[allow(dead_code)]
    #[inline]
    pub fn try_claim_put(&self) -> FixedSpscTryPutClaim<'_> {
        let ptrs = self.claim_pointers();
        let header = unsafe { &*ptrs.header_ptr() };
        if is_closed_fast(header) {
            return FixedSpscTryPutClaim::Closed;
        }
        let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_put(header, enqueue_pos, 1, capacity, capacity_usize) == 0 {
            return if is_closed_fast(header) {
                FixedSpscTryPutClaim::Closed
            } else {
                FixedSpscTryPutClaim::Full
            };
        }
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        FixedSpscTryPutClaim::Claimed(FixedSpscClaimedSlot {
            _borrow: PhantomData,
            ptrs,
            index,
            pos: enqueue_pos,
            published: false,
        })
    }

    #[inline(always)]
    fn try_put_empty(&self) -> TryPutMany {
        if is_closed_acquire(self.header()) {
            TryPutMany::Closed
        } else {
            TryPutMany::Stored(0)
        }
    }

    pub unsafe fn try_put_batch_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return self.try_put_empty();
        }
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        if is_closed_fast(header) {
            return TryPutMany::Closed;
        }
        let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let claim_count =
            self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
        if claim_count == 0 {
            return if is_closed_fast(header) {
                TryPutMany::Closed
            } else {
                TryPutMany::Full
            };
        }
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            copy_slots_into_ring(
                base.add(self.layout.payload_offset),
                self.layout.record_size,
                capacity_usize,
                index,
                source,
                claim_count,
                self.memory.is_mirrored(),
            );
            let next_pos = enqueue_pos + claim_count as u64;
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        TryPutMany::Stored(claim_count)
    }

    pub unsafe fn try_put_many_from_slices(&self, slices: &[(usize, usize)]) -> TryPutMany {
        if slices.is_empty() {
            return self.try_put_empty();
        }
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        if is_closed_fast(header) {
            return TryPutMany::Closed;
        }
        let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let claim_count =
            self.available_for_put(header, enqueue_pos, slices.len(), capacity, capacity_usize);
        if claim_count == 0 {
            return if is_closed_fast(header) {
                TryPutMany::Closed
            } else {
                TryPutMany::Full
            };
        }
        let record_size = self.layout.record_size;
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            let payload_base = base.add(self.layout.payload_offset);
            let first = (capacity_usize - index).min(claim_count);
            for (offset, &(src_addr, _len)) in slices[..first].iter().enumerate() {
                std::ptr::copy_nonoverlapping(
                    src_addr as *const u8,
                    payload_base.add((index + offset) * record_size),
                    record_size,
                );
            }
            for (slot_idx, &(src_addr, _len)) in slices[first..claim_count].iter().enumerate() {
                std::ptr::copy_nonoverlapping(
                    src_addr as *const u8,
                    payload_base.add(slot_idx * record_size),
                    record_size,
                );
            }

            let next_pos = enqueue_pos + claim_count as u64;
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        TryPutMany::Stored(claim_count)
    }

    pub unsafe fn try_put_many_repeated_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return self.try_put_empty();
        }
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        if is_closed_fast(header) {
            return TryPutMany::Closed;
        }
        let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let claim_count =
            self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
        if claim_count == 0 {
            return if is_closed_fast(header) {
                TryPutMany::Closed
            } else {
                TryPutMany::Full
            };
        }
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            copy_repeated_into_ring(
                base.add(self.layout.payload_offset),
                self.layout.record_size,
                capacity_usize,
                index,
                source,
                claim_count,
                self.memory.is_mirrored(),
            );
            let next_pos = enqueue_pos + claim_count as u64;
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        TryPutMany::Stored(claim_count)
    }

    #[inline]
    pub fn try_claim_get(&self) -> FixedSpscTryGetClaim<'_> {
        let ptrs = self.claim_pointers();
        let header = unsafe { &*ptrs.header_ptr() };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_get(header, dequeue_pos, 1, capacity, capacity_usize) == 0 {
            return if closed_before {
                FixedSpscTryGetClaim::Closed
            } else {
                FixedSpscTryGetClaim::Empty
            };
        }
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);
        FixedSpscTryGetClaim::Loaded(FixedSpscClaimedRecord {
            _borrow: PhantomData,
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
                _borrow: PhantomData,
                ptrs,
                pos: 0,
                count: 0,
                released: true,
            });
        }
        let header = unsafe { &*ptrs.header_ptr() };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let available =
            self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
        if available == 0 {
            return if closed_before {
                FixedSpscTryGetManyClaim::Closed
            } else {
                FixedSpscTryGetManyClaim::Empty
            };
        }
        FixedSpscTryGetManyClaim::Loaded(FixedSpscClaimedRecords {
            _borrow: PhantomData,
            ptrs,
            pos: dequeue_pos,
            count: available,
            released: false,
        })
    }

    #[inline]
    pub unsafe fn try_get_into_ptr(&self, target: *mut u8) -> TryGetFixedInto {
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_get(header, dequeue_pos, 1, capacity, capacity_usize) == 0 {
            return if closed_before {
                TryGetFixedInto::Closed
            } else {
                TryGetFixedInto::Empty
            };
        }
        let record_size = self.layout.record_size;
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            let payload_base = base.add(self.layout.payload_offset);
            std::ptr::copy_nonoverlapping(
                payload_base.add(index * record_size),
                target,
                record_size,
            );
            let next_pos = dequeue_pos + 1;
            header.dequeue_pos.value.store(next_pos, Ordering::Release);
            notify_producers(header);
        }
        TryGetFixedInto::Loaded(record_size)
    }

    pub unsafe fn try_get_batch_into_ptr(
        &self,
        target: *mut u8,
        lengths_out: Option<*mut u64>,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        if max_messages == 0 {
            return TryGetManyFixedInto::Loaded(0);
        }
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let claim_count =
            self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
        if claim_count == 0 {
            return if closed_before {
                TryGetManyFixedInto::Closed
            } else {
                TryGetManyFixedInto::Empty
            };
        }
        let record_size = self.layout.record_size;
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            copy_slots_from_ring(
                base.add(self.layout.payload_offset),
                record_size,
                capacity_usize,
                index,
                target,
                claim_count,
                self.memory.is_mirrored(),
            );
            if let Some(lengths_ptr) = lengths_out {
                fill_fixed_u64_lengths(lengths_ptr, claim_count, record_size as u64);
            }
            let next_pos = dequeue_pos + claim_count as u64;
            header.dequeue_pos.value.store(next_pos, Ordering::Release);
            notify_producers(header);
        }
        TryGetManyFixedInto::Loaded(claim_count)
    }

    #[inline]
    pub(crate) fn try_claim_put_raw(&self) -> Result<(u64, usize, usize), TryPut> {
        let ptrs = self.claim_pointers();
        let header = unsafe { &*ptrs.header_ptr() };
        if is_closed_fast(header) {
            return Err(TryPut::Closed);
        }
        let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_put(header, enqueue_pos, 1, capacity, capacity_usize) == 0 {
            return Err(if is_closed_fast(header) {
                TryPut::Closed
            } else {
                TryPut::Full
            });
        }
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        let ptr_addr = unsafe { ptrs.payload_base_ptr().add(index * ptrs.record_size) } as usize;
        Ok((enqueue_pos, ptr_addr, ptrs.record_size))
    }

    #[inline]
    pub(crate) unsafe fn publish_put_raw(&self, pos: u64) {
        let next_pos = pos + 1;
        unsafe {
            let header = self.header();
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
    }

    #[inline]
    pub(crate) fn try_claim_get_raw(&self) -> Result<(u64, usize, usize), TryGetFixedInto> {
        let ptrs = self.claim_pointers();
        let header = unsafe { &*ptrs.header_ptr() };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_get(header, dequeue_pos, 1, capacity, capacity_usize) == 0 {
            return Err(if closed_before {
                TryGetFixedInto::Closed
            } else {
                TryGetFixedInto::Empty
            });
        }
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);
        let ptr_addr = unsafe { ptrs.payload_base_ptr().add(index * ptrs.record_size) } as usize;
        Ok((dequeue_pos, ptr_addr, ptrs.record_size))
    }

    #[inline]
    pub(crate) unsafe fn release_get_raw(&self, pos: u64) {
        let next_pos = pos + 1;
        unsafe {
            let header = self.header();
            header.dequeue_pos.value.store(next_pos, Ordering::Release);
            notify_producers(header);
        }
    }

    #[inline(always)]
    fn claim_pointers(&self) -> FixedSpscClaimPointers {
        let base = self.memory.base_ptr();
        FixedSpscClaimPointers {
            header: base as usize,
            payload_base: unsafe { base.add(self.layout.payload_offset) } as usize,
            record_size: self.layout.record_size,
            capacity: self.layout.capacity as u64,
            capacity_mask: self.layout.capacity_mask,
        }
    }

    #[inline(always)]
    fn available_for_put(
        &self,
        header: &Header,
        enqueue_pos: u64,
        requested: usize,
        capacity: u64,
        capacity_usize: usize,
    ) -> usize {
        let cached_deq = self.producer.cached_dequeue_pos.load(Ordering::Relaxed);
        let mut used = enqueue_pos.saturating_sub(cached_deq);
        let requested = requested.min(capacity_usize);
        if used >= capacity || (capacity - used) < requested as u64 {
            let refreshed = self.refresh_cached_dequeue_pos(header);
            used = enqueue_pos.saturating_sub(refreshed);
            if used >= capacity {
                return 0;
            }
        }
        ((capacity - used) as usize).min(requested)
    }

    #[inline(always)]
    fn available_for_get(
        &self,
        header: &Header,
        dequeue_pos: u64,
        requested: usize,
        capacity: u64,
        capacity_usize: usize,
    ) -> usize {
        let cached_enq = self.consumer.cached_enqueue_pos.load(Ordering::Relaxed);
        let mut available = cached_enq.saturating_sub(dequeue_pos);
        let requested = requested.min(capacity_usize);
        if available < requested as u64 {
            let refreshed = self.refresh_cached_enqueue_pos(header);
            available = refreshed.saturating_sub(dequeue_pos);
        }
        debug_assert!(available <= capacity);
        (available as usize).min(requested)
    }

    #[inline(always)]
    fn refresh_cached_dequeue_pos(&self, header: &Header) -> u64 {
        #[cfg(test)]
        self.dequeue_refresh_count.fetch_add(1, Ordering::Relaxed);
        let pos = header.dequeue_pos.value.load(Ordering::Acquire);
        self.producer
            .cached_dequeue_pos
            .store(pos, Ordering::Relaxed);
        pos
    }

    #[inline(always)]
    fn refresh_cached_enqueue_pos(&self, header: &Header) -> u64 {
        #[cfg(test)]
        self.enqueue_refresh_count.fetch_add(1, Ordering::Relaxed);
        let pos = header.enqueue_pos.value.load(Ordering::Acquire);
        self.consumer
            .cached_enqueue_pos
            .store(pos, Ordering::Relaxed);
        pos
    }
}

#[cfg(test)]
#[allow(dead_code)]
impl FixedSpscClaimedSlot<'_> {
    #[inline(always)]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        unsafe {
            self.ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.record_size)
        }
    }

    #[inline(always)]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.as_mut_ptr(), self.ptrs.record_size) }
    }

    #[inline]
    pub fn publish(&mut self) {
        if self.published {
            return;
        }
        let next_pos = self.pos + 1;
        unsafe {
            let header = &*self.ptrs.header_ptr();
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        self.published = true;
    }
}

impl FixedSpscClaimedRecord<'_> {
    #[inline(always)]
    pub fn as_ptr(&self) -> *const u8 {
        unsafe {
            self.ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.record_size)
        }
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.as_ptr(), self.ptrs.record_size) }
    }

    #[inline]
    pub fn release(&mut self) {
        if self.released {
            return;
        }
        let next_pos = self.pos + 1;
        unsafe {
            let header = &*self.ptrs.header_ptr();
            header.dequeue_pos.value.store(next_pos, Ordering::Release);
            notify_producers(header);
        }
        self.released = true;
    }
}

impl Drop for FixedSpscClaimedRecord<'_> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

impl FixedSpscClaimedRecords<'_> {
    #[inline(always)]
    pub fn len(&self) -> usize {
        self.count
    }

    #[inline(always)]
    pub fn as_slice(&self, offset: usize) -> &[u8] {
        debug_assert!(offset < self.count);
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

    #[inline]
    fn release(&mut self) {
        if self.released || self.count == 0 {
            return;
        }
        let next_pos = self.pos + self.count as u64;
        unsafe {
            let header = &*self.ptrs.header_ptr();
            header.dequeue_pos.value.store(next_pos, Ordering::Release);
            notify_producers(header);
        }
        self.released = true;
    }
}

impl Drop for FixedSpscClaimedRecords<'_> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(loom))]
    use super::*;

    #[cfg(not(any(miri, loom)))]
    #[test]
    fn fixed_spsc_caches_remote_cursors_and_wraps_cleanly() {
        let ring = FixedSpscRing::create(256, 64).expect("ring");
        assert!(ring.memory.is_mirrored());

        let rec = [0x5Au8; 64];
        for _ in 0..256 {
            assert_eq!(
                unsafe { ring.try_put_from_ptr(rec.as_ptr()) },
                TryPut::Stored
            );
        }
        assert_eq!(ring.dequeue_refresh_count.load(Ordering::Relaxed), 0);
        assert_eq!(unsafe { ring.try_put_from_ptr(rec.as_ptr()) }, TryPut::Full);
        assert_eq!(ring.dequeue_refresh_count.load(Ordering::Relaxed), 1);

        let mut out = vec![0u8; 200 * 64];
        assert_eq!(
            unsafe { ring.try_get_batch_into_ptr(out.as_mut_ptr(), None, 200) },
            TryGetManyFixedInto::Loaded(200)
        );
        assert_eq!(ring.enqueue_refresh_count.load(Ordering::Relaxed), 1);

        // Next 199 single gets must not refresh `enqueue_pos` from shared memory!
        let mut single = [0u8; 64];
        for _ in 0..56 {
            assert_eq!(
                unsafe { ring.try_get_into_ptr(single.as_mut_ptr()) },
                TryGetFixedInto::Loaded(64)
            );
            assert_eq!(single, rec);
        }
        assert_eq!(ring.enqueue_refresh_count.load(Ordering::Relaxed), 1);

        // Batch wraparound across virtual mirror boundary.
        let batch: Vec<u8> = (0..200u8).flat_map(|i| [i; 64]).collect();
        assert_eq!(
            unsafe { ring.try_put_batch_from_ptr(batch.as_ptr(), 200) },
            TryPutMany::Stored(200)
        );
        assert_eq!(
            unsafe { ring.try_get_batch_into_ptr(out.as_mut_ptr(), None, 200) },
            TryGetManyFixedInto::Loaded(200)
        );
        assert_eq!(out, batch);
    }

    #[cfg(not(loom))]
    #[test]
    fn fixed_spsc_claim_put_aborts_cleanly_when_not_published() {
        let ring = FixedSpscRing::create(4, 8).expect("ring");
        {
            let mut slot = match ring.try_claim_put() {
                FixedSpscTryPutClaim::Claimed(s) => s,
                _ => panic!("expected claim"),
            };
            slot.as_mut_slice().copy_from_slice(b"aborted!");
            // Drop without calling `publish()`.
        }
        assert_eq!(ring.qsize(), 0);
        assert!(matches!(ring.try_claim_get(), FixedSpscTryGetClaim::Empty));

        {
            let mut slot = match ring.try_claim_put() {
                FixedSpscTryPutClaim::Claimed(s) => s,
                _ => panic!("expected claim"),
            };
            slot.as_mut_slice().copy_from_slice(b"commit!!");
            slot.publish();
        }
        assert_eq!(ring.qsize(), 1);
        let rec = match ring.try_claim_get() {
            FixedSpscTryGetClaim::Loaded(r) => r,
            _ => panic!("expected record"),
        };
        assert_eq!(rec.as_slice(), b"commit!!");
        drop(rec);
        assert_eq!(ring.qsize(), 0);
    }

    #[cfg(not(loom))]
    #[test]
    fn fixed_spsc_ring_observes_external_cursor_advances_across_handles() {
        let ring1 = FixedSpscRing::create(4, 8).expect("ring1");
        let (name, cap, rec_size) = ring1.descriptor();
        let ring2 = FixedSpscRing::open(name, cap, rec_size).expect("ring2");

        assert_eq!(
            unsafe { ring2.try_put_from_ptr(b"first...".as_ptr()) },
            TryPut::Stored
        );
        assert_eq!(
            unsafe { ring1.try_put_from_ptr(b"second..".as_ptr()) },
            TryPut::Stored
        );
        assert_eq!(ring1.qsize(), 2);

        let mut scratch = [0u8; 8];
        assert_eq!(
            unsafe { ring2.try_get_into_ptr(scratch.as_mut_ptr()) },
            TryGetFixedInto::Loaded(8)
        );
        assert_eq!(&scratch, b"first...");
        assert_eq!(
            unsafe { ring1.try_get_into_ptr(scratch.as_mut_ptr()) },
            TryGetFixedInto::Loaded(8)
        );
        assert_eq!(&scratch, b"second..");
        assert_eq!(ring1.qsize(), 0);
    }
}
