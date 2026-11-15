#[cfg(not(loom))]
use crate::layout::CACHE_LINE;
use crate::layout::{
    advance_ring_index, fill_fixed_u64_lengths, initialize_spsc_region, is_closed_acquire,
    is_closed_fast, ring_index, validate_header_common, Header, SpscLayout, FLAG_SPSC_VAR,
};
use crate::ring::{
    copy_repeated_into_ring, copy_slots_from_ring, copy_slots_into_ring, TryGetInto, TryGetMany,
    TryPut, TryPutMany,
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

pub struct SpscRing {
    memory: SharedMemory,
    layout: SpscLayout,
    producer: PaddedSpscProducer,
    consumer: PaddedSpscConsumer,
    #[cfg(test)]
    enqueue_refresh_count: AtomicU64,
    #[cfg(test)]
    dequeue_refresh_count: AtomicU64,
}

#[cfg(test)]
#[allow(dead_code)]
pub enum SpscTryPutClaim<'a> {
    Claimed(SpscClaimedSlot<'a>),
    Full,
    Closed,
}

pub enum SpscTryGetClaim<'a> {
    Loaded(SpscClaimedMessage<'a>),
    Empty,
    Closed,
}

pub enum SpscTryGetManyClaim<'a> {
    Loaded(SpscClaimedMessages<'a>),
    Empty,
    Closed,
}

#[derive(Clone, Copy)]
struct SpscClaimPointers {
    header: usize,
    lengths_base: usize,
    payload_base: usize,
    slot_size: usize,
    capacity: u64,
    capacity_mask: u64,
}

impl SpscClaimPointers {
    #[inline(always)]
    fn header_ptr(self) -> *const Header {
        self.header as *const Header
    }

    #[inline(always)]
    fn lengths_base_ptr(self) -> *mut u32 {
        self.lengths_base as *mut u32
    }

    #[inline(always)]
    fn payload_base_ptr(self) -> *mut u8 {
        self.payload_base as *mut u8
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub struct SpscClaimedSlot<'a> {
    _borrow: PhantomData<&'a SpscRing>,
    ptrs: SpscClaimPointers,
    index: usize,
    pos: u64,
    published: bool,
}

pub struct SpscClaimedMessage<'a> {
    _borrow: PhantomData<&'a SpscRing>,
    ptrs: SpscClaimPointers,
    index: usize,
    pos: u64,
    len: usize,
    released: bool,
}

pub struct SpscClaimedMessages<'a> {
    _borrow: PhantomData<&'a SpscRing>,
    ptrs: SpscClaimPointers,
    pos: u64,
    count: usize,
    released: bool,
}

unsafe impl Send for SpscRing {}
unsafe impl Sync for SpscRing {}

impl SpscRing {
    pub fn create(capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = SpscLayout::new(capacity, slot_size)?;
        let memory =
            SharedMemory::create_ring(layout.total_len, layout.payload_offset, layout.mirror_len)?;
        unsafe {
            initialize_spsc_region(memory.base_ptr(), &layout);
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

    pub fn open(name: &str, capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = SpscLayout::new(capacity, slot_size)?;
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
                layout.slot_size,
                FLAG_SPSC_VAR,
                "slot_size",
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
            self.layout.slot_size,
        )
    }

    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.layout.capacity
    }

    #[inline(always)]
    pub fn slot_size(&self) -> usize {
        self.layout.slot_size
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
    pub unsafe fn try_put_from_ptr(&self, source: *const u8, payload_size: usize) -> TryPut {
        let slot_size = self.layout.slot_size;
        debug_assert!(payload_size <= slot_size);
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
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            if payload_size > 0 {
                let payload_base = base.add(self.layout.payload_offset);
                std::ptr::copy_nonoverlapping(
                    source,
                    payload_base.add(index * slot_size),
                    payload_size,
                );
            }
            let lengths_base = base.add(self.layout.lengths_offset) as *mut u32;
            *lengths_base.add(index) = payload_size as u32;
            let next_pos = enqueue_pos + 1;
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        TryPut::Stored
    }

    #[cfg(test)]
    #[allow(dead_code)]
    #[inline]
    pub fn try_claim_put(&self) -> SpscTryPutClaim<'_> {
        let ptrs = self.claim_pointers();
        let header = unsafe { &*ptrs.header_ptr() };
        if is_closed_fast(header) {
            return SpscTryPutClaim::Closed;
        }
        let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_put(header, enqueue_pos, 1, capacity, capacity_usize) == 0 {
            return if is_closed_fast(header) {
                SpscTryPutClaim::Closed
            } else {
                SpscTryPutClaim::Full
            };
        }
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        SpscTryPutClaim::Claimed(SpscClaimedSlot {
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
        stride: usize,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return self.try_put_empty();
        }
        let slot_size = self.layout.slot_size;
        debug_assert!(stride <= slot_size);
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
            let payload_base = base.add(self.layout.payload_offset);
            let lengths_base = base.add(self.layout.lengths_offset) as *mut u32;
            if stride == slot_size {
                copy_slots_into_ring(
                    payload_base,
                    slot_size,
                    capacity_usize,
                    index,
                    source,
                    claim_count,
                    self.memory.is_mirrored(),
                );
            } else if stride > 0 {
                copy_packed_into_slots(
                    payload_base,
                    slot_size,
                    capacity_usize,
                    index,
                    source,
                    stride,
                    claim_count,
                );
            }
            fill_ring_u32_lengths(
                lengths_base,
                capacity_usize,
                index,
                claim_count,
                stride as u32,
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
        let slot_size = self.layout.slot_size;
        let index = ring_index(enqueue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            let payload_base = base.add(self.layout.payload_offset);
            let lengths_base = base.add(self.layout.lengths_offset) as *mut u32;
            let first = (capacity_usize - index).min(claim_count);
            for (offset, &(src_addr, len)) in slices[..first].iter().enumerate() {
                let slot_idx = index + offset;
                if len > 0 {
                    std::ptr::copy_nonoverlapping(
                        src_addr as *const u8,
                        payload_base.add(slot_idx * slot_size),
                        len,
                    );
                }
                *lengths_base.add(slot_idx) = len as u32;
            }
            for (slot_idx, &(src_addr, len)) in slices[first..claim_count].iter().enumerate() {
                if len > 0 {
                    std::ptr::copy_nonoverlapping(
                        src_addr as *const u8,
                        payload_base.add(slot_idx * slot_size),
                        len,
                    );
                }
                *lengths_base.add(slot_idx) = len as u32;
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
        payload_size: usize,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return self.try_put_empty();
        }
        let slot_size = self.layout.slot_size;
        debug_assert!(payload_size <= slot_size);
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
            let payload_base = base.add(self.layout.payload_offset);
            let lengths_base = base.add(self.layout.lengths_offset) as *mut u32;
            if payload_size == slot_size {
                copy_repeated_into_ring(
                    payload_base,
                    slot_size,
                    capacity_usize,
                    index,
                    source,
                    claim_count,
                    self.memory.is_mirrored(),
                );
            } else if payload_size > 0 {
                let first = (capacity_usize - index).min(claim_count);
                for offset in 0..first {
                    std::ptr::copy_nonoverlapping(
                        source,
                        payload_base.add((index + offset) * slot_size),
                        payload_size,
                    );
                }
                let second = claim_count - first;
                for slot_idx in 0..second {
                    std::ptr::copy_nonoverlapping(
                        source,
                        payload_base.add(slot_idx * slot_size),
                        payload_size,
                    );
                }
            }
            fill_ring_u32_lengths(
                lengths_base,
                capacity_usize,
                index,
                claim_count,
                payload_size as u32,
            );

            let next_pos = enqueue_pos + claim_count as u64;
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        TryPutMany::Stored(claim_count)
    }

    #[inline]
    pub fn try_claim_get(&self) -> SpscTryGetClaim<'_> {
        let ptrs = self.claim_pointers();
        let header = unsafe { &*ptrs.header_ptr() };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_get(header, dequeue_pos, 1, capacity, capacity_usize) == 0 {
            return if closed_before {
                SpscTryGetClaim::Closed
            } else {
                SpscTryGetClaim::Empty
            };
        }
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);
        let len = unsafe { *ptrs.lengths_base_ptr().add(index) as usize };
        SpscTryGetClaim::Loaded(SpscClaimedMessage {
            _borrow: PhantomData,
            ptrs,
            index,
            pos: dequeue_pos,
            len,
            released: false,
        })
    }

    pub fn try_claim_get_many(&self, max_messages: usize) -> SpscTryGetManyClaim<'_> {
        let ptrs = self.claim_pointers();
        if max_messages == 0 {
            return SpscTryGetManyClaim::Loaded(SpscClaimedMessages {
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
                SpscTryGetManyClaim::Closed
            } else {
                SpscTryGetManyClaim::Empty
            };
        }
        SpscTryGetManyClaim::Loaded(SpscClaimedMessages {
            _borrow: PhantomData,
            ptrs,
            pos: dequeue_pos,
            count: available,
            released: false,
        })
    }

    #[inline]
    pub unsafe fn try_get_into_ptr(&self, target: *mut u8, max_len: usize) -> TryGetInto {
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_get(header, dequeue_pos, 1, capacity, capacity_usize) == 0 {
            return if closed_before {
                TryGetInto::Closed
            } else {
                TryGetInto::Empty
            };
        }
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);
        unsafe {
            let len = *(base.add(self.layout.lengths_offset) as *const u32).add(index) as usize;
            if len > max_len {
                return TryGetInto::PayloadTooLarge(len);
            }
            if len > 0 {
                let payload_base = base.add(self.layout.payload_offset);
                std::ptr::copy_nonoverlapping(
                    payload_base.add(index * self.layout.slot_size),
                    target,
                    len,
                );
            }
            let next_pos = dequeue_pos + 1;
            header.dequeue_pos.value.store(next_pos, Ordering::Release);
            notify_producers(header);
            TryGetInto::Loaded(len)
        }
    }

    pub unsafe fn try_get_batch_into_ptr(
        &self,
        target: *mut u8,
        target_stride: usize,
        lengths_out: Option<*mut u64>,
        check_stride: bool,
        max_messages: usize,
    ) -> TryGetMany {
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        let base = self.memory.base_ptr();
        let header = unsafe { &*(base as *const Header) };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let available =
            self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
        if available == 0 {
            return if closed_before {
                TryGetMany::Closed
            } else {
                TryGetMany::Empty
            };
        }

        let slot_size = self.layout.slot_size;
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);

        unsafe {
            let lengths_base = base.add(self.layout.lengths_offset) as *const u32;
            let payload_base = base.add(self.layout.payload_offset);

            // Fast contiguous bulk `memcpy` when `target_stride == slot_size` and every slot fills `slot_size`.
            if target_stride == slot_size
                && ring_u32_lengths_all_equal(
                    lengths_base,
                    capacity_usize,
                    index,
                    available,
                    slot_size as u32,
                )
            {
                copy_slots_from_ring(
                    payload_base,
                    slot_size,
                    capacity_usize,
                    index,
                    target,
                    available,
                    self.memory.is_mirrored(),
                );
                if let Some(lengths_ptr) = lengths_out {
                    fill_fixed_u64_lengths(lengths_ptr, available, slot_size as u64);
                }
                let next_pos = dequeue_pos + available as u64;
                header.dequeue_pos.value.store(next_pos, Ordering::Release);
                notify_producers(header);
                return TryGetMany::Loaded(available);
            }

            // Fast packed-stride path when `target_stride < slot_size` and every slot has `len == target_stride`.
            if target_stride < slot_size
                && ring_u32_lengths_all_equal(
                    lengths_base,
                    capacity_usize,
                    index,
                    available,
                    target_stride as u32,
                )
            {
                if target_stride > 0 {
                    copy_slots_into_packed(
                        payload_base,
                        slot_size,
                        capacity_usize,
                        index,
                        target,
                        target_stride,
                        available,
                    );
                }
                if let Some(lengths_ptr) = lengths_out {
                    fill_fixed_u64_lengths(lengths_ptr, available, target_stride as u64);
                }
                let next_pos = dequeue_pos + available as u64;
                header.dequeue_pos.value.store(next_pos, Ordering::Release);
                notify_producers(header);
                return TryGetMany::Loaded(available);
            }

            let mut claim_count = available;
            if check_stride && target_stride < slot_size {
                let mut valid = 0usize;
                let mut scan_idx = index;
                while valid < available {
                    let len = *lengths_base.add(scan_idx) as usize;
                    if len > target_stride {
                        if valid == 0 {
                            return TryGetMany::PayloadTooLarge(len);
                        }
                        break;
                    }
                    valid += 1;
                    scan_idx = advance_ring_index(scan_idx, capacity_usize);
                }
                claim_count = valid;
            }

            // Variable-length per-slot copy.
            let mut dst = target;
            let first = (capacity_usize - index).min(claim_count);
            if let Some(lengths_ptr) = lengths_out {
                let mut lptr = lengths_ptr;
                for offset in 0..first {
                    let slot_idx = index + offset;
                    let len = *lengths_base.add(slot_idx) as usize;
                    let copy_len = len.min(target_stride);
                    if copy_len > 0 {
                        std::ptr::copy_nonoverlapping(
                            payload_base.add(slot_idx * slot_size),
                            dst,
                            copy_len,
                        );
                    }
                    std::ptr::write_unaligned(lptr, len as u64);
                    lptr = lptr.add(1);
                    dst = dst.add(target_stride);
                }
                let second = claim_count - first;
                for slot_idx in 0..second {
                    let len = *lengths_base.add(slot_idx) as usize;
                    let copy_len = len.min(target_stride);
                    if copy_len > 0 {
                        std::ptr::copy_nonoverlapping(
                            payload_base.add(slot_idx * slot_size),
                            dst,
                            copy_len,
                        );
                    }
                    std::ptr::write_unaligned(lptr, len as u64);
                    lptr = lptr.add(1);
                    dst = dst.add(target_stride);
                }
            } else {
                for offset in 0..first {
                    let slot_idx = index + offset;
                    let len = *lengths_base.add(slot_idx) as usize;
                    let copy_len = len.min(target_stride);
                    if copy_len > 0 {
                        std::ptr::copy_nonoverlapping(
                            payload_base.add(slot_idx * slot_size),
                            dst,
                            copy_len,
                        );
                    }
                    dst = dst.add(target_stride);
                }
                let second = claim_count - first;
                for slot_idx in 0..second {
                    let len = *lengths_base.add(slot_idx) as usize;
                    let copy_len = len.min(target_stride);
                    if copy_len > 0 {
                        std::ptr::copy_nonoverlapping(
                            payload_base.add(slot_idx * slot_size),
                            dst,
                            copy_len,
                        );
                    }
                    dst = dst.add(target_stride);
                }
            }

            let next_pos = dequeue_pos + claim_count as u64;
            header.dequeue_pos.value.store(next_pos, Ordering::Release);
            notify_producers(header);
            TryGetMany::Loaded(claim_count)
        }
    }

    #[inline]
    pub(crate) fn try_claim_put_raw(&self) -> Result<(usize, u64, usize, usize), TryPut> {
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
        let ptr_addr = unsafe { ptrs.payload_base_ptr().add(index * ptrs.slot_size) } as usize;
        Ok((index, enqueue_pos, ptr_addr, ptrs.slot_size))
    }

    #[inline]
    pub(crate) unsafe fn publish_put_raw(&self, index: usize, pos: u64, len: usize) {
        debug_assert!(len <= self.layout.slot_size);
        let next_pos = pos + 1;
        unsafe {
            let base = self.memory.base_ptr();
            let lengths_base = base.add(self.layout.lengths_offset) as *mut u32;
            *lengths_base.add(index) = len as u32;
            let header = &*(base as *const Header);
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
    }

    #[inline]
    pub(crate) fn try_claim_get_raw(&self) -> Result<(u64, usize, usize), TryGetInto> {
        let ptrs = self.claim_pointers();
        let header = unsafe { &*ptrs.header_ptr() };
        let closed_before = is_closed_acquire(header);
        let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        if self.available_for_get(header, dequeue_pos, 1, capacity, capacity_usize) == 0 {
            return Err(if closed_before {
                TryGetInto::Closed
            } else {
                TryGetInto::Empty
            });
        }
        let index = ring_index(dequeue_pos, capacity, self.layout.capacity_mask);
        let len = unsafe { *ptrs.lengths_base_ptr().add(index) as usize };
        let ptr_addr = unsafe { ptrs.payload_base_ptr().add(index * ptrs.slot_size) } as usize;
        Ok((dequeue_pos, ptr_addr, len))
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
    fn claim_pointers(&self) -> SpscClaimPointers {
        let base = self.memory.base_ptr();
        SpscClaimPointers {
            header: base as usize,
            lengths_base: unsafe { base.add(self.layout.lengths_offset) } as usize,
            payload_base: unsafe { base.add(self.layout.payload_offset) } as usize,
            slot_size: self.layout.slot_size,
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
impl SpscClaimedSlot<'_> {
    #[inline(always)]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        unsafe {
            self.ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.slot_size)
        }
    }

    #[inline(always)]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.as_mut_ptr(), self.ptrs.slot_size) }
    }

    #[inline]
    pub fn publish(&mut self, len: usize) {
        if self.published {
            return;
        }
        assert!(len <= self.ptrs.slot_size, "payload exceeds slot_size");
        let next_pos = self.pos + 1;
        unsafe {
            *self.ptrs.lengths_base_ptr().add(self.index) = len as u32;
            let header = &*self.ptrs.header_ptr();
            header.enqueue_pos.value.store(next_pos, Ordering::Release);
            notify_consumers(header);
        }
        self.published = true;
    }
}

impl SpscClaimedMessage<'_> {
    #[inline(always)]
    pub fn as_ptr(&self) -> *const u8 {
        unsafe {
            self.ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.slot_size)
        }
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.as_ptr(), self.len) }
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

impl Drop for SpscClaimedMessage<'_> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

impl SpscClaimedMessages<'_> {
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
            let len = *self.ptrs.lengths_base_ptr().add(index) as usize;
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(index * self.ptrs.slot_size);
            std::slice::from_raw_parts(payload, len)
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

impl Drop for SpscClaimedMessages<'_> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

#[inline(always)]
unsafe fn fill_ring_u32_lengths(
    lengths_base: *mut u32,
    capacity: usize,
    index: usize,
    count: usize,
    value: u32,
) {
    let first = (capacity - index).min(count);
    unsafe {
        std::slice::from_raw_parts_mut(lengths_base.add(index), first).fill(value);
        let second = count - first;
        if second > 0 {
            std::slice::from_raw_parts_mut(lengths_base, second).fill(value);
        }
    }
}

#[inline(always)]
unsafe fn ring_u32_lengths_all_equal(
    lengths_base: *const u32,
    capacity: usize,
    index: usize,
    count: usize,
    expected: u32,
) -> bool {
    let first = (capacity - index).min(count);
    unsafe {
        if !slice_u32_all_equal(
            std::slice::from_raw_parts(lengths_base.add(index), first),
            expected,
        ) {
            return false;
        }
        let second = count - first;
        if second > 0 {
            return slice_u32_all_equal(std::slice::from_raw_parts(lengths_base, second), expected);
        }
        true
    }
}

#[inline(always)]
fn slice_u32_all_equal(slice: &[u32], expected: u32) -> bool {
    let mut i = 0usize;
    let n = slice.len();
    while i + 8 <= n {
        let diff = (slice[i] ^ expected)
            | (slice[i + 1] ^ expected)
            | (slice[i + 2] ^ expected)
            | (slice[i + 3] ^ expected)
            | (slice[i + 4] ^ expected)
            | (slice[i + 5] ^ expected)
            | (slice[i + 6] ^ expected)
            | (slice[i + 7] ^ expected);
        if diff != 0 {
            return false;
        }
        i += 8;
    }
    while i < n {
        if slice[i] != expected {
            return false;
        }
        i += 1;
    }
    true
}

#[inline(always)]
unsafe fn copy_packed_segment_into_slots<const N: usize>(
    mut src: *const u8,
    mut slot_ptr: *mut u8,
    slot_size: usize,
    count: usize,
) -> *const u8 {
    unsafe {
        for _ in 0..count {
            std::ptr::copy_nonoverlapping(src.cast::<[u8; N]>(), slot_ptr.cast::<[u8; N]>(), 1);
            src = src.add(N);
            slot_ptr = slot_ptr.add(slot_size);
        }
        src
    }
}

#[inline(always)]
unsafe fn copy_packed_into_slots(
    payload_base: *mut u8,
    slot_size: usize,
    capacity: usize,
    index: usize,
    source: *const u8,
    stride: usize,
    count: usize,
) {
    let first = (capacity - index).min(count);
    let second = count - first;
    unsafe {
        let first_dst = payload_base.add(index * slot_size);
        match stride {
            8 => {
                let src = copy_packed_segment_into_slots::<8>(source, first_dst, slot_size, first);
                if second > 0 {
                    let _ =
                        copy_packed_segment_into_slots::<8>(src, payload_base, slot_size, second);
                }
            }
            16 => {
                let src = copy_packed_segment_into_slots::<16>(source, first_dst, slot_size, first);
                if second > 0 {
                    let _ =
                        copy_packed_segment_into_slots::<16>(src, payload_base, slot_size, second);
                }
            }
            32 => {
                let src = copy_packed_segment_into_slots::<32>(source, first_dst, slot_size, first);
                if second > 0 {
                    let _ =
                        copy_packed_segment_into_slots::<32>(src, payload_base, slot_size, second);
                }
            }
            64 => {
                let src = copy_packed_segment_into_slots::<64>(source, first_dst, slot_size, first);
                if second > 0 {
                    let _ =
                        copy_packed_segment_into_slots::<64>(src, payload_base, slot_size, second);
                }
            }
            128 => {
                let src =
                    copy_packed_segment_into_slots::<128>(source, first_dst, slot_size, first);
                if second > 0 {
                    let _ =
                        copy_packed_segment_into_slots::<128>(src, payload_base, slot_size, second);
                }
            }
            256 => {
                let src =
                    copy_packed_segment_into_slots::<256>(source, first_dst, slot_size, first);
                if second > 0 {
                    let _ =
                        copy_packed_segment_into_slots::<256>(src, payload_base, slot_size, second);
                }
            }
            _ => {
                let mut src = source;
                for offset in 0..first {
                    std::ptr::copy_nonoverlapping(
                        src,
                        payload_base.add((index + offset) * slot_size),
                        stride,
                    );
                    src = src.add(stride);
                }
                for slot_idx in 0..second {
                    std::ptr::copy_nonoverlapping(
                        src,
                        payload_base.add(slot_idx * slot_size),
                        stride,
                    );
                    src = src.add(stride);
                }
            }
        }
    }
}

#[inline(always)]
unsafe fn copy_slots_segment_into_packed<const N: usize>(
    mut slot_ptr: *const u8,
    slot_size: usize,
    mut dst: *mut u8,
    count: usize,
) -> *mut u8 {
    unsafe {
        for _ in 0..count {
            std::ptr::copy_nonoverlapping(slot_ptr.cast::<[u8; N]>(), dst.cast::<[u8; N]>(), 1);
            slot_ptr = slot_ptr.add(slot_size);
            dst = dst.add(N);
        }
        dst
    }
}

#[inline(always)]
unsafe fn copy_slots_into_packed(
    payload_base: *const u8,
    slot_size: usize,
    capacity: usize,
    index: usize,
    target: *mut u8,
    stride: usize,
    count: usize,
) {
    let first = (capacity - index).min(count);
    let second = count - first;
    unsafe {
        let first_src = payload_base.add(index * slot_size);
        match stride {
            8 => {
                let dst = copy_slots_segment_into_packed::<8>(first_src, slot_size, target, first);
                if second > 0 {
                    let _ =
                        copy_slots_segment_into_packed::<8>(payload_base, slot_size, dst, second);
                }
            }
            16 => {
                let dst = copy_slots_segment_into_packed::<16>(first_src, slot_size, target, first);
                if second > 0 {
                    let _ =
                        copy_slots_segment_into_packed::<16>(payload_base, slot_size, dst, second);
                }
            }
            32 => {
                let dst = copy_slots_segment_into_packed::<32>(first_src, slot_size, target, first);
                if second > 0 {
                    let _ =
                        copy_slots_segment_into_packed::<32>(payload_base, slot_size, dst, second);
                }
            }
            64 => {
                let dst = copy_slots_segment_into_packed::<64>(first_src, slot_size, target, first);
                if second > 0 {
                    let _ =
                        copy_slots_segment_into_packed::<64>(payload_base, slot_size, dst, second);
                }
            }
            128 => {
                let dst =
                    copy_slots_segment_into_packed::<128>(first_src, slot_size, target, first);
                if second > 0 {
                    let _ =
                        copy_slots_segment_into_packed::<128>(payload_base, slot_size, dst, second);
                }
            }
            256 => {
                let dst =
                    copy_slots_segment_into_packed::<256>(first_src, slot_size, target, first);
                if second > 0 {
                    let _ =
                        copy_slots_segment_into_packed::<256>(payload_base, slot_size, dst, second);
                }
            }
            _ => {
                let mut dst = target;
                for offset in 0..first {
                    std::ptr::copy_nonoverlapping(
                        payload_base.add((index + offset) * slot_size),
                        dst,
                        stride,
                    );
                    dst = dst.add(stride);
                }
                for slot_idx in 0..second {
                    std::ptr::copy_nonoverlapping(
                        payload_base.add(slot_idx * slot_size),
                        dst,
                        stride,
                    );
                    dst = dst.add(stride);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(loom))]
    use super::*;

    #[cfg(not(loom))]
    #[test]
    fn spsc_ring_preserves_variable_lengths_without_leaking_stale_slot_bytes() {
        let ring = SpscRing::create(4, 8).expect("ring");
        assert_eq!(
            unsafe { ring.try_put_from_ptr(b"12345678".as_ptr(), 8) },
            TryPut::Stored
        );
        let mut scratch = [0u8; 8];
        assert_eq!(
            unsafe { ring.try_get_into_ptr(scratch.as_mut_ptr(), scratch.len()) },
            TryGetInto::Loaded(8)
        );
        assert_eq!(&scratch, b"12345678");

        // Wrap around to slot 0 with a shorter payload; consumer buffer must NOT get stale tail!
        for _ in 0..3 {
            assert_eq!(
                unsafe { ring.try_put_from_ptr(b"x".as_ptr(), 1) },
                TryPut::Stored
            );
            assert_eq!(
                unsafe { ring.try_get_into_ptr(scratch.as_mut_ptr(), scratch.len()) },
                TryGetInto::Loaded(1)
            );
        }

        assert_eq!(
            unsafe { ring.try_put_from_ptr(b"ab".as_ptr(), 2) },
            TryPut::Stored
        );
        let mut out = [0u8; 8];
        let mut len_out = 0u64;
        assert_eq!(
            unsafe {
                ring.try_get_batch_into_ptr(out.as_mut_ptr(), 8, Some(&mut len_out), true, 1)
            },
            TryGetMany::Loaded(1)
        );
        assert_eq!(len_out, 2);
        assert_eq!(&out, b"ab\0\0\0\0\0\0");
    }

    #[cfg(not(any(miri, loom)))]
    #[test]
    fn spsc_ring_full_slot_batch_wraps_across_mirror() {
        let ring = SpscRing::create(256, 64).expect("ring");
        assert!(ring.memory.is_mirrored());

        let batch: Vec<u8> = (0..200u8).flat_map(|i| [i; 64]).collect();
        let mut out = vec![0u8; 200 * 64];

        for _ in 0..4 {
            assert_eq!(
                unsafe { ring.try_put_batch_from_ptr(batch.as_ptr(), 64, 200) },
                TryPutMany::Stored(200)
            );
            assert_eq!(
                unsafe { ring.try_get_batch_into_ptr(out.as_mut_ptr(), 64, None, true, 200) },
                TryGetMany::Loaded(200)
            );
            assert_eq!(out, batch);
        }
        assert_eq!(ring.dequeue_refresh_count.load(Ordering::Relaxed), 3);
    }

    #[cfg(not(loom))]
    #[test]
    fn spsc_claim_put_supports_variable_length_and_abort() {
        let ring = SpscRing::create(4, 16).expect("ring");
        {
            let mut slot = match ring.try_claim_put() {
                SpscTryPutClaim::Claimed(s) => s,
                _ => panic!("expected claim"),
            };
            slot.as_mut_slice()[..5].copy_from_slice(b"abort");
        }
        assert_eq!(ring.qsize(), 0);

        {
            let mut slot = match ring.try_claim_put() {
                SpscTryPutClaim::Claimed(s) => s,
                _ => panic!("expected claim"),
            };
            slot.as_mut_slice()[..5].copy_from_slice(b"hello");
            slot.publish(5);
        }
        let msg = match ring.try_claim_get() {
            SpscTryGetClaim::Loaded(m) => m,
            _ => panic!("expected message"),
        };
        assert_eq!(msg.as_slice(), b"hello");
    }

    #[cfg(not(loom))]
    #[test]
    fn spsc_ring_observes_external_cursor_advances_across_handles() {
        let ring1 = SpscRing::create(4, 16).expect("ring1");
        let (name, cap, slot) = ring1.descriptor();
        let ring2 = SpscRing::open(name, cap, slot).expect("ring2");

        assert_eq!(
            unsafe { ring2.try_put_from_ptr(b"first".as_ptr(), 5) },
            TryPut::Stored
        );
        assert_eq!(
            unsafe { ring1.try_put_from_ptr(b"second".as_ptr(), 6) },
            TryPut::Stored
        );
        assert_eq!(ring1.qsize(), 2);

        let mut scratch = [0u8; 16];
        assert_eq!(
            unsafe { ring2.try_get_into_ptr(scratch.as_mut_ptr(), scratch.len()) },
            TryGetInto::Loaded(5)
        );
        assert_eq!(&scratch[..5], b"first");
        assert_eq!(
            unsafe { ring1.try_get_into_ptr(scratch.as_mut_ptr(), scratch.len()) },
            TryGetInto::Loaded(6)
        );
        assert_eq!(&scratch[..6], b"second");
        assert_eq!(ring1.qsize(), 0);
    }
}
