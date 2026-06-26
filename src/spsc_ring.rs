use crate::layout::{
    advance_ring_index, header_ptr, payload_ptr, ring_index, validate_header, Header, Layout,
    SlotMeta,
};
#[cfg(test)]
use crate::ring::TryGet;
use crate::ring::{
    TryGetFixedInto, TryGetInto, TryGetMany, TryGetManyFixedInto, TryPut, TryPutMany,
};
use crate::shared_memory::SharedMemory;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};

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
pub struct SpscBatchPayload {
    pub ptr: usize,
    pub len: usize,
}

#[derive(Clone, Copy)]
struct SpscClaimPointers {
    header: usize,
    payload_base: usize,
    slots_base: usize,
    slot_size: usize,
    capacity: u64,
    capacity_mask: u64,
}

impl SpscClaimPointers {
    #[inline(always)]
    fn payload_base_ptr(self) -> *mut u8 {
        self.payload_base as *mut u8
    }

    #[inline(always)]
    fn header_ptr(self) -> *mut Header {
        self.header as *mut Header
    }

    #[inline(always)]
    fn slot_ptr(self, index: usize) -> *mut SlotMeta {
        unsafe { (self.slots_base as *mut SlotMeta).add(index) }
    }
}

pub struct SpscClaimedSlot<'a> {
    ring: &'a SpscRing,
    ptrs: SpscClaimPointers,
    index: usize,
    pos: u64,
    published: bool,
}

pub struct SpscClaimedMessage<'a> {
    ring: &'a SpscRing,
    ptrs: SpscClaimPointers,
    index: usize,
    pos: u64,
    len: usize,
    released: bool,
}

pub struct SpscClaimedMessages<'a> {
    ring: &'a SpscRing,
    ptrs: SpscClaimPointers,
    pos: u64,
    count: usize,
    released: bool,
}

pub struct SpscRing {
    memory: SharedMemory,
    layout: Layout,
    enqueue_pos: AtomicU64,
    dequeue_pos: AtomicU64,
    cached_enqueue_pos: AtomicU64,
    cached_dequeue_pos: AtomicU64,
    #[cfg(test)]
    enqueue_refresh_count: AtomicU64,
    #[cfg(test)]
    dequeue_refresh_count: AtomicU64,
}

unsafe impl Send for SpscRing {}
unsafe impl Sync for SpscRing {}

#[inline(always)]
fn needs_payload_size_prescan(target_stride: usize, slot_size: usize) -> bool {
    target_stride < slot_size
}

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

impl SpscRing {
    pub fn create(capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = Layout::new(capacity, slot_size)?;
        let memory = SharedMemory::create(layout.total_len)?;
        unsafe {
            crate::layout::initialize_region(memory.as_mut_slice().as_mut_ptr(), &layout);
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

    pub fn open(name: &str, capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = Layout::new(capacity, slot_size)?;
        let memory = SharedMemory::open(name, layout.total_len)?;
        let (enqueue_pos, dequeue_pos) = unsafe {
            let header = &*header_ptr(memory.as_mut_slice().as_mut_ptr(), &layout);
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
        assert!(
            data.len() <= self.layout.slot_size,
            "payload exceeds slot_size"
        );
        let mut claim = match self.try_claim_put() {
            SpscTryPutClaim::Claimed(claim) => claim,
            SpscTryPutClaim::Full => return TryPut::Full,
            SpscTryPutClaim::Closed => return TryPut::Closed,
        };
        claim.as_mut_slice()[..data.len()].copy_from_slice(data);
        claim.publish(data.len());
        TryPut::Stored
    }

    pub unsafe fn try_put_from_ptr(&self, source: *const u8, payload_size: usize) -> TryPut {
        let slot_size = self.layout.slot_size;
        assert!(payload_size <= slot_size, "payload exceeds slot_size");
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryPut::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity = self.layout.capacity as u64;
            if capacity == 1 {
                let dequeue_pos = (*header).dequeue_pos.value.load(Ordering::Acquire);
                if enqueue_pos.saturating_sub(dequeue_pos) >= 1 {
                    return TryPut::Full;
                }
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let index = ring_index(enqueue_pos, capacity, capacity_mask);
            let slot = &*slots_base.add(index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - enqueue_pos as i64;
            if diff == 0 {
                if payload_size > 0 {
                    let payload_offset = self.layout.payload_offset;
                    let payload_base = base.add(payload_offset);
                    std::ptr::copy_nonoverlapping(
                        source,
                        payload_base.add(index * slot_size),
                        payload_size,
                    );
                }
                slot.len.store(payload_size as u32, Ordering::Relaxed);
                let next_pos = enqueue_pos + 1;
                slot.sequence.store(next_pos, Ordering::Release);
                self.enqueue_pos.store(next_pos, Ordering::Relaxed);
                (*header)
                    .enqueue_pos
                    .value
                    .store(next_pos, Ordering::Release);
                TryPut::Stored
            } else if diff < 0 {
                TryPut::Full
            } else {
                std::hint::spin_loop();
                TryPut::Full
            }
        }
    }

    pub unsafe fn try_put_full_slot_from_ptr(&self, source: *const u8) -> TryPut {
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryPut::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity = self.layout.capacity as u64;
            if capacity == 1 {
                let dequeue_pos = (*header).dequeue_pos.value.load(Ordering::Acquire);
                if enqueue_pos.saturating_sub(dequeue_pos) >= 1 {
                    return TryPut::Full;
                }
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let payload_offset = self.layout.payload_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            let index = ring_index(enqueue_pos, capacity, capacity_mask);
            let slot = &*slots_base.add(index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - enqueue_pos as i64;
            if diff == 0 {
                std::ptr::copy_nonoverlapping(
                    source,
                    payload_base.add(index * slot_size),
                    slot_size,
                );
                slot.len.store(slot_size as u32, Ordering::Relaxed);
                let next_pos = enqueue_pos + 1;
                slot.sequence.store(next_pos, Ordering::Release);
                self.enqueue_pos.store(next_pos, Ordering::Relaxed);
                (*header)
                    .enqueue_pos
                    .value
                    .store(next_pos, Ordering::Release);
                TryPut::Stored
            } else if diff < 0 {
                TryPut::Full
            } else {
                std::hint::spin_loop();
                TryPut::Full
            }
        }
    }

    pub unsafe fn try_put_many_from_ptr(
        &self,
        source: *const u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryPutMany {
        let slot_size = self.layout.slot_size;
        assert!(payload_size <= slot_size, "payload exceeds slot_size");
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        if payload_size == slot_size {
            return unsafe { self.try_put_many_full_slots_from_ptr_nonempty(source, max_messages) };
        }
        unsafe { self.try_put_many_from_ptr_nonempty(source, payload_size, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_from_ptr_nonempty(
        &self,
        source: *const u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let slot_size = self.layout.slot_size;
        debug_assert!(
            payload_size < slot_size,
            "full-slot payloads use the full-slot path"
        );
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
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
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            if payload_size == 0 {
                publish_claimed_full_slots(
                    slots_base,
                    enqueue_pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    payload_size as u32,
                    claim_count,
                );
            } else {
                let mut source_ptr = source;
                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut publish_sequence = enqueue_pos + 1;
                let mut index = ring_index(enqueue_pos, capacity, capacity_mask);
                for _ in 0..claim_count {
                    let slot = &*slots_base.add(index);
                    let payload = payload_base.add(index * slot_size);
                    std::ptr::copy_nonoverlapping(source_ptr, payload, payload_size);
                    source_ptr = source_ptr.add(payload_size);
                    slot.len.store(payload_size as u32, Ordering::Relaxed);
                    slot.sequence.store(publish_sequence, Ordering::Release);
                    publish_sequence += 1;
                    index = advance_ring_index(index, capacity_usize);
                }
            }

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
        payload_size: usize,
        max_messages: usize,
    ) -> TryPutMany {
        let slot_size = self.layout.slot_size;
        assert!(payload_size <= slot_size, "payload exceeds slot_size");
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        if payload_size == slot_size {
            return unsafe {
                self.try_put_many_repeated_full_slots_from_ptr_nonempty(source, max_messages)
            };
        }
        unsafe { self.try_put_many_repeated_from_ptr_nonempty(source, payload_size, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_repeated_from_ptr_nonempty(
        &self,
        source: *const u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let slot_size = self.layout.slot_size;
        debug_assert!(
            payload_size < slot_size,
            "full-slot payloads use the full-slot path"
        );
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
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
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            if payload_size == 0 {
                publish_claimed_full_slots(
                    slots_base,
                    enqueue_pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    payload_size as u32,
                    claim_count,
                );
            } else {
                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut publish_sequence = enqueue_pos + 1;
                let mut index = ring_index(enqueue_pos, capacity, capacity_mask);
                for _ in 0..claim_count {
                    let slot = &*slots_base.add(index);
                    std::ptr::copy_nonoverlapping(
                        source,
                        payload_base.add(index * slot_size),
                        payload_size,
                    );
                    slot.len.store(payload_size as u32, Ordering::Relaxed);
                    slot.sequence.store(publish_sequence, Ordering::Release);
                    publish_sequence += 1;
                    index = advance_ring_index(index, capacity_usize);
                }
            }

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_repeated_full_slots_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_repeated_full_slots_from_ptr_nonempty(source, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_repeated_full_slots_from_ptr_nonempty(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryPutMany::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            copy_repeated_full_slot_records_into_slots(
                base,
                &self.layout,
                enqueue_pos,
                source,
                claim_count,
            );
            publish_claimed_full_slots(
                slots_base,
                enqueue_pos,
                capacity_usize,
                capacity,
                capacity_mask,
                slot_size as u32,
                claim_count,
            );

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_full_slots_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_full_slots_from_ptr_nonempty(source, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_full_slots_from_ptr_nonempty(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryPutMany::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            copy_full_slot_records_into_slots(base, &self.layout, enqueue_pos, source, claim_count);
            publish_claimed_full_slots(
                slots_base,
                enqueue_pos,
                capacity_usize,
                capacity,
                capacity_mask,
                slot_size as u32,
                claim_count,
            );

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_full_slots_from_ptr_array(
        &self,
        sources: *const usize,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_full_slots_from_ptr_array_nonempty(sources, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_full_slots_from_ptr_array_nonempty(
        &self,
        sources: *const usize,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryPutMany::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let payload_offset = self.layout.payload_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            let mut publish_sequence = enqueue_pos + 1;
            let mut index = ring_index(enqueue_pos, capacity, capacity_mask);
            let payload_base = base.add(payload_offset);
            let mut sources_ptr = sources;
            let mut copied = 0;
            if claim_count > 1 {
                let first_source = sources_ptr.read() as *const u8;
                let mut prefix_count = 1;
                while prefix_count < claim_count
                    && sources_ptr.add(prefix_count).read() as *const u8 == first_source
                {
                    prefix_count += 1;
                }
                if prefix_count > 1 {
                    copy_repeated_full_slot_records_into_slots(
                        base,
                        &self.layout,
                        enqueue_pos,
                        first_source,
                        prefix_count,
                    );
                    publish_claimed_full_slots(
                        slots_base,
                        enqueue_pos,
                        capacity_usize,
                        capacity,
                        capacity_mask,
                        slot_size as u32,
                        prefix_count,
                    );
                    publish_sequence += prefix_count as u64;
                    index = ring_index(enqueue_pos + prefix_count as u64, capacity, capacity_mask);
                    sources_ptr = sources_ptr.add(prefix_count);
                    copied = prefix_count;
                } else {
                    let slot = &*slots_base.add(index);
                    std::ptr::copy_nonoverlapping(
                        first_source,
                        payload_base.add(index * slot_size),
                        slot_size,
                    );
                    slot.len.store(slot_size as u32, Ordering::Relaxed);
                    slot.sequence.store(publish_sequence, Ordering::Release);
                    publish_sequence += 1;
                    index = advance_ring_index(index, capacity_usize);
                    sources_ptr = sources_ptr.add(1);
                    copied = 1;
                }
            }
            while copied + 4 <= claim_count {
                let source0 = sources_ptr.read() as *const u8;
                let source1 = sources_ptr.add(1).read() as *const u8;
                let source2 = sources_ptr.add(2).read() as *const u8;
                let source3 = sources_ptr.add(3).read() as *const u8;

                let slot0 = &*slots_base.add(index);
                let target0 = payload_base.add(index * slot_size);
                index = advance_ring_index(index, capacity_usize);
                let slot1 = &*slots_base.add(index);
                let target1 = payload_base.add(index * slot_size);
                index = advance_ring_index(index, capacity_usize);
                let slot2 = &*slots_base.add(index);
                let target2 = payload_base.add(index * slot_size);
                index = advance_ring_index(index, capacity_usize);
                let slot3 = &*slots_base.add(index);
                let target3 = payload_base.add(index * slot_size);
                index = advance_ring_index(index, capacity_usize);

                std::ptr::copy_nonoverlapping(source0, target0, slot_size);
                slot0.len.store(slot_size as u32, Ordering::Relaxed);
                slot0.sequence.store(publish_sequence, Ordering::Release);
                publish_sequence += 1;

                std::ptr::copy_nonoverlapping(source1, target1, slot_size);
                slot1.len.store(slot_size as u32, Ordering::Relaxed);
                slot1.sequence.store(publish_sequence, Ordering::Release);
                publish_sequence += 1;

                std::ptr::copy_nonoverlapping(source2, target2, slot_size);
                slot2.len.store(slot_size as u32, Ordering::Relaxed);
                slot2.sequence.store(publish_sequence, Ordering::Release);
                publish_sequence += 1;

                std::ptr::copy_nonoverlapping(source3, target3, slot_size);
                slot3.len.store(slot_size as u32, Ordering::Relaxed);
                slot3.sequence.store(publish_sequence, Ordering::Release);
                publish_sequence += 1;

                sources_ptr = sources_ptr.add(4);
                copied += 4;
            }
            while copied < claim_count {
                let slot = &*slots_base.add(index);
                let source = sources_ptr.read() as *const u8;
                sources_ptr = sources_ptr.add(1);
                std::ptr::copy_nonoverlapping(
                    source,
                    payload_base.add(index * slot_size),
                    slot_size,
                );
                slot.len.store(slot_size as u32, Ordering::Relaxed);
                slot.sequence.store(publish_sequence, Ordering::Release);
                publish_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
                copied += 1;
            }

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_from_payloads(
        &self,
        payloads: *const SpscBatchPayload,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_from_payloads_nonempty(payloads, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_from_payloads_nonempty(
        &self,
        payloads: *const SpscBatchPayload,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryPutMany::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_put(header, enqueue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            let mut publish_sequence = enqueue_pos + 1;
            let mut index = ring_index(enqueue_pos, capacity, capacity_mask);
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let mut payloads_ptr = payloads;
            for _ in 0..claim_count {
                let slot = &*slots_base.add(index);
                let payload = payloads_ptr.read();
                payloads_ptr = payloads_ptr.add(1);
                if payload.len > 0 {
                    let target = payload_base.add(index * slot_size);
                    std::ptr::copy_nonoverlapping(payload.ptr as *const u8, target, payload.len);
                }
                slot.len.store(payload.len as u32, Ordering::Relaxed);
                slot.sequence.store(publish_sequence, Ordering::Release);
                publish_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
            }

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub fn try_claim_put(&self) -> SpscTryPutClaim<'_> {
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return SpscTryPutClaim::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            if self.layout.capacity == 1 {
                let dequeue_pos = (*header).dequeue_pos.value.load(Ordering::Acquire);
                if enqueue_pos.saturating_sub(dequeue_pos) >= 1 {
                    return SpscTryPutClaim::Full;
                }
            }
            let capacity = self.layout.capacity as u64;
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let index = ring_index(enqueue_pos, capacity, capacity_mask);
            let slot = &*slots_base.add(index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - enqueue_pos as i64;
            if diff == 0 {
                SpscTryPutClaim::Claimed(SpscClaimedSlot {
                    ring: self,
                    ptrs: self.claim_pointers_from_base_header(base, header),
                    index,
                    pos: enqueue_pos,
                    published: false,
                })
            } else if diff < 0 {
                SpscTryPutClaim::Full
            } else {
                std::hint::spin_loop();
                SpscTryPutClaim::Full
            }
        }
    }

    #[cfg(test)]
    pub fn try_get(&self) -> TryGet {
        let mut claim = match self.try_get_claim() {
            SpscTryGetClaim::Loaded(claim) => claim,
            SpscTryGetClaim::Empty => return TryGet::Empty,
            SpscTryGetClaim::Closed => return TryGet::Closed,
        };
        let data = claim.as_slice();
        let mut out = vec![0_u8; data.len()];
        if !data.is_empty() {
            out.copy_from_slice(data);
        }
        claim.release();
        TryGet::Loaded(out)
    }

    pub fn try_get_claim(&self) -> SpscTryGetClaim<'_> {
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return SpscTryGetClaim::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity = self.layout.capacity as u64;
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let index = ring_index(dequeue_pos, capacity, capacity_mask);
            let slot = &*slots_base.add(index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - (dequeue_pos + 1) as i64;
            if diff < 0 {
                return SpscTryGetClaim::Empty;
            }
            if diff > 0 {
                std::hint::spin_loop();
                return SpscTryGetClaim::Empty;
            }
            let len = slot.len.load(Ordering::Relaxed) as usize;
            SpscTryGetClaim::Loaded(SpscClaimedMessage {
                ring: self,
                ptrs: self.claim_pointers_from_base_header(base, header),
                index,
                pos: dequeue_pos,
                len,
                released: false,
            })
        }
    }

    pub fn try_get_many_claim(&self, max_messages: usize) -> SpscTryGetManyClaim<'_> {
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        let ptrs = self.claim_pointers_from_base_header(base, header);
        if max_messages == 0 {
            return SpscTryGetManyClaim::Loaded(SpscClaimedMessages {
                ring: self,
                ptrs,
                pos: self.dequeue_pos.load(Ordering::Relaxed),
                count: 0,
                released: false,
            });
        }
        self.try_get_many_claim_nonempty(max_messages)
    }

    pub(crate) fn try_get_many_claim_nonempty(
        &self,
        max_messages: usize,
    ) -> SpscTryGetManyClaim<'_> {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        let ptrs = self.claim_pointers_from_base_header(base, header);
        if is_closed_header(header) {
            return SpscTryGetManyClaim::Closed;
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
            return SpscTryGetManyClaim::Empty;
        }
        let claim_count = available;
        SpscTryGetManyClaim::Loaded(SpscClaimedMessages {
            ring: self,
            ptrs,
            pos: dequeue_pos,
            count: claim_count,
            released: false,
        })
    }

    pub unsafe fn try_get_many_into_ptr(
        &self,
        target: *mut u8,
        target_stride: usize,
        max_messages: usize,
    ) -> TryGetMany {
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        unsafe { self.try_get_many_into_ptr_nonempty(target, target_stride, max_messages) }
    }

    pub(crate) unsafe fn try_get_many_into_ptr_nonempty(
        &self,
        target: *mut u8,
        target_stride: usize,
        max_messages: usize,
    ) -> TryGetMany {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetMany::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let max_claim = available;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
            if check_payload_size {
                let mut remaining = max_claim;
                let mut target_ptr = target;
                let mut release_sequence = dequeue_pos + capacity;
                let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
                while remaining > 0 {
                    let slot = &*slots_base.add(index);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
                    if len > target_stride {
                        if remaining == max_claim {
                            return TryGetMany::PayloadTooLarge(len);
                        }
                        break;
                    }
                    if len > 0 {
                        let payload = payload_base.add(index * slot_size);
                        std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                    }
                    target_ptr = target_ptr.add(target_stride);
                    slot.sequence.store(release_sequence, Ordering::Release);
                    release_sequence += 1;
                    index = advance_ring_index(index, capacity_usize);
                    remaining -= 1;
                }

                let copied = max_claim - remaining;
                debug_assert_ne!(copied, 0);
                let next_pos = dequeue_pos + copied as u64;
                self.dequeue_pos.store(next_pos, Ordering::Relaxed);
                (*header)
                    .dequeue_pos
                    .value
                    .store(next_pos, Ordering::Release);
                return TryGetMany::Loaded(copied);
            }

            let claim_count = max_claim;
            let mut target_ptr = target;
            let mut release_sequence = dequeue_pos + capacity;
            let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
            for _ in 0..claim_count {
                let slot = &*slots_base.add(index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                if len > 0 {
                    let payload = payload_base.add(index * slot_size);
                    std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                }
                target_ptr = target_ptr.add(target_stride);
                slot.sequence.store(release_sequence, Ordering::Release);
                release_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetMany::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_into_ptr(&self, target: *mut u8, target_stride: usize) -> TryGetInto {
        let slot_size = self.layout.slot_size;
        let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetInto::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity = self.layout.capacity as u64;
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let index = ring_index(dequeue_pos, capacity, capacity_mask);
            let slot = &*slots_base.add(index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - (dequeue_pos + 1) as i64;
            if diff < 0 {
                return TryGetInto::Empty;
            }
            if diff > 0 {
                std::hint::spin_loop();
                return TryGetInto::Empty;
            }
            let checked_len = if check_payload_size {
                let len = slot.len.load(Ordering::Relaxed) as usize;
                if len > target_stride {
                    return TryGetInto::PayloadTooLarge(len);
                }
                len
            } else {
                0
            };
            let len = if check_payload_size {
                checked_len
            } else {
                slot.len.load(Ordering::Relaxed) as usize
            };
            if len > 0 {
                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let payload = payload_base.add(index * slot_size);
                std::ptr::copy_nonoverlapping(payload, target, len);
            }
            slot.sequence
                .store(dequeue_pos + capacity, Ordering::Release);

            let next_pos = dequeue_pos + 1;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetInto::Loaded(len)
        }
    }

    pub unsafe fn try_get_many_into_ptr_with_lengths(
        &self,
        target: *mut u8,
        target_stride: usize,
        lengths: *mut usize,
        max_messages: usize,
    ) -> TryGetMany {
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetMany::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let max_claim = available;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
            let mut lengths_ptr = lengths;
            if check_payload_size {
                let mut remaining = max_claim;
                let mut target_ptr = target;
                let mut release_sequence = dequeue_pos + capacity;
                let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
                while remaining > 0 {
                    let slot = &*slots_base.add(index);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
                    if len > target_stride {
                        if remaining == max_claim {
                            return TryGetMany::PayloadTooLarge(len);
                        }
                        break;
                    }
                    lengths_ptr.write(len);
                    lengths_ptr = lengths_ptr.add(1);
                    if len > 0 {
                        let payload = payload_base.add(index * slot_size);
                        std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                    }
                    target_ptr = target_ptr.add(target_stride);
                    slot.sequence.store(release_sequence, Ordering::Release);
                    release_sequence += 1;
                    index = advance_ring_index(index, capacity_usize);
                    remaining -= 1;
                }

                let copied = max_claim - remaining;
                debug_assert_ne!(copied, 0);
                let next_pos = dequeue_pos + copied as u64;
                self.dequeue_pos.store(next_pos, Ordering::Relaxed);
                (*header)
                    .dequeue_pos
                    .value
                    .store(next_pos, Ordering::Release);
                return TryGetMany::Loaded(copied);
            }

            let claim_count = max_claim;
            let mut target_ptr = target;
            let mut release_sequence = dequeue_pos + capacity;
            let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
            for _ in 0..claim_count {
                let slot = &*slots_base.add(index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                lengths_ptr.write(len);
                lengths_ptr = lengths_ptr.add(1);
                if len > 0 {
                    let payload = payload_base.add(index * slot_size);
                    std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                }
                target_ptr = target_ptr.add(target_stride);
                slot.sequence.store(release_sequence, Ordering::Release);
                release_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetMany::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_many_into_ptr_with_u64_lengths(
        &self,
        target: *mut u8,
        target_stride: usize,
        lengths: *mut u64,
        max_messages: usize,
    ) -> TryGetMany {
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetMany::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let max_claim = available;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
            let mut lengths_ptr = lengths as *mut u8;
            if check_payload_size {
                let mut remaining = max_claim;
                let mut target_ptr = target;
                let mut release_sequence = dequeue_pos + capacity;
                let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
                while remaining > 0 {
                    let slot = &*slots_base.add(index);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
                    if len > target_stride {
                        if remaining == max_claim {
                            return TryGetMany::PayloadTooLarge(len);
                        }
                        break;
                    }
                    std::ptr::write_unaligned(lengths_ptr as *mut u64, len as u64);
                    lengths_ptr = lengths_ptr.add(size_of::<u64>());
                    if len > 0 {
                        let payload = payload_base.add(index * slot_size);
                        std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                    }
                    target_ptr = target_ptr.add(target_stride);
                    slot.sequence.store(release_sequence, Ordering::Release);
                    release_sequence += 1;
                    index = advance_ring_index(index, capacity_usize);
                    remaining -= 1;
                }

                let copied = max_claim - remaining;
                debug_assert_ne!(copied, 0);
                let next_pos = dequeue_pos + copied as u64;
                self.dequeue_pos.store(next_pos, Ordering::Relaxed);
                (*header)
                    .dequeue_pos
                    .value
                    .store(next_pos, Ordering::Release);
                return TryGetMany::Loaded(copied);
            }

            let claim_count = max_claim;
            let mut target_ptr = target;
            let mut release_sequence = dequeue_pos + capacity;
            let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
            for _ in 0..claim_count {
                let slot = &*slots_base.add(index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                std::ptr::write_unaligned(lengths_ptr as *mut u64, len as u64);
                lengths_ptr = lengths_ptr.add(size_of::<u64>());
                if len > 0 {
                    let payload = payload_base.add(index * slot_size);
                    std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                }
                target_ptr = target_ptr.add(target_stride);
                slot.sequence.store(release_sequence, Ordering::Release);
                release_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetMany::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_many_full_stride_into_ptr(
        &self,
        target: *mut u8,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        if max_messages == 0 {
            return TryGetManyFixedInto::Loaded(0);
        }
        unsafe { self.try_get_many_full_stride_into_ptr_nonempty(target, max_messages) }
    }

    pub(crate) unsafe fn try_get_many_full_stride_into_ptr_nonempty(
        &self,
        target: *mut u8,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetManyFixedInto::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryGetManyFixedInto::Empty;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let mut target_ptr = target;
            let mut release_sequence = dequeue_pos + capacity;
            let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
            for _ in 0..claim_count {
                let slot = &*slots_base.add(index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                let payload = payload_base.add(index * slot_size);
                std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                target_ptr = target_ptr.add(slot_size);
                slot.sequence.store(release_sequence, Ordering::Release);
                release_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetManyFixedInto::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_many_full_stride_into_ptr_with_lengths(
        &self,
        target: *mut u8,
        lengths: *mut usize,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        if max_messages == 0 {
            return TryGetManyFixedInto::Loaded(0);
        }
        unsafe {
            self.try_get_many_full_stride_into_ptr_with_lengths_nonempty(
                target,
                lengths,
                max_messages,
            )
        }
    }

    pub(crate) unsafe fn try_get_many_full_stride_into_ptr_with_lengths_nonempty(
        &self,
        target: *mut u8,
        lengths: *mut usize,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetManyFixedInto::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryGetManyFixedInto::Empty;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let mut target_ptr = target;
            let mut lengths_ptr = lengths;
            let mut release_sequence = dequeue_pos + capacity;
            let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
            for _ in 0..claim_count {
                let slot = &*slots_base.add(index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                lengths_ptr.write(len);
                lengths_ptr = lengths_ptr.add(1);
                let payload = payload_base.add(index * slot_size);
                std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                target_ptr = target_ptr.add(slot_size);
                slot.sequence.store(release_sequence, Ordering::Release);
                release_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetManyFixedInto::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_many_full_stride_into_ptr_with_u64_lengths(
        &self,
        target: *mut u8,
        lengths: *mut u64,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        if max_messages == 0 {
            return TryGetManyFixedInto::Loaded(0);
        }
        unsafe {
            self.try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty(
                target,
                lengths,
                max_messages,
            )
        }
    }

    pub(crate) unsafe fn try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty(
        &self,
        target: *mut u8,
        lengths: *mut u64,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetManyFixedInto::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let available =
                self.available_for_get(header, dequeue_pos, max_messages, capacity, capacity_usize);
            if available == 0 {
                return TryGetManyFixedInto::Empty;
            }
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            let payload_offset = self.layout.payload_offset;
            let payload_base = base.add(payload_offset);
            let mut target_ptr = target;
            let mut lengths_ptr = lengths as *mut u8;
            let mut release_sequence = dequeue_pos + capacity;
            let mut index = ring_index(dequeue_pos, capacity, capacity_mask);
            for _ in 0..claim_count {
                let slot = &*slots_base.add(index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                std::ptr::write_unaligned(lengths_ptr as *mut u64, len as u64);
                lengths_ptr = lengths_ptr.add(size_of::<u64>());
                let payload = payload_base.add(index * slot_size);
                std::ptr::copy_nonoverlapping(payload, target_ptr, len);
                target_ptr = target_ptr.add(slot_size);
                slot.sequence.store(release_sequence, Ordering::Release);
                release_sequence += 1;
                index = advance_ring_index(index, capacity_usize);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetManyFixedInto::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_many_fixed_into_ptr_unchecked(
        &self,
        target: *mut u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        assert!(
            payload_size <= self.layout.slot_size,
            "payload exceeds slot_size"
        );
        if max_messages == 0 {
            return TryGetManyFixedInto::Loaded(0);
        }
        unsafe {
            self.try_get_many_fixed_into_ptr_unchecked_nonempty(target, payload_size, max_messages)
        }
    }

    pub(crate) unsafe fn try_get_many_fixed_into_ptr_unchecked_nonempty(
        &self,
        target: *mut u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        debug_assert_ne!(max_messages, 0);
        debug_assert!(payload_size <= self.layout.slot_size);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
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
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            copy_packed_records_from_slots_unchecked(
                base,
                &self.layout,
                dequeue_pos,
                target,
                payload_size,
                claim_count,
            );
            release_claimed_sequences(
                slots_base,
                dequeue_pos,
                capacity_usize,
                capacity,
                capacity_mask,
                claim_count,
            );

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetManyFixedInto::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_fixed_into_ptr_unchecked(
        &self,
        target: *mut u8,
        payload_size: usize,
    ) -> TryGetFixedInto {
        let slot_size = self.layout.slot_size;
        assert!(payload_size <= slot_size, "payload exceeds slot_size");
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetFixedInto::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity = self.layout.capacity as u64;
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let payload_offset = self.layout.payload_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            let index = ring_index(dequeue_pos, capacity, capacity_mask);
            let slot = &*slots_base.add(index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - (dequeue_pos + 1) as i64;
            if diff < 0 {
                return TryGetFixedInto::Empty;
            }
            if diff > 0 {
                std::hint::spin_loop();
                return TryGetFixedInto::Empty;
            }
            if payload_size > 0 {
                let payload = payload_base.add(index * slot_size);
                std::ptr::copy_nonoverlapping(payload, target, payload_size);
            }
            slot.sequence
                .store(dequeue_pos + capacity, Ordering::Release);

            let next_pos = dequeue_pos + 1;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetFixedInto::Loaded(payload_size)
        }
    }

    pub unsafe fn try_get_fixed_into_ptr(&self, target: *mut u8) -> TryGetFixedInto {
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
        if is_closed_header(header) {
            return TryGetFixedInto::Closed;
        }
        unsafe {
            let slot_size = self.layout.slot_size;
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let capacity = self.layout.capacity as u64;
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let payload_offset = self.layout.payload_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            let index = ring_index(dequeue_pos, capacity, capacity_mask);
            let slot = &*slots_base.add(index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - (dequeue_pos + 1) as i64;
            if diff < 0 {
                return TryGetFixedInto::Empty;
            }
            if diff > 0 {
                std::hint::spin_loop();
                return TryGetFixedInto::Empty;
            }
            let payload = payload_base.add(index * slot_size);
            std::ptr::copy_nonoverlapping(payload, target, slot_size);
            slot.sequence
                .store(dequeue_pos + capacity, Ordering::Release);

            let next_pos = dequeue_pos + 1;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetFixedInto::Loaded(slot_size)
        }
    }

    pub unsafe fn try_get_many_full_slots_into_ptr(
        &self,
        target: *mut u8,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        if max_messages == 0 {
            return TryGetManyFixedInto::Loaded(0);
        }
        unsafe { self.try_get_many_full_slots_into_ptr_nonempty(target, max_messages) }
    }

    pub(crate) unsafe fn try_get_many_full_slots_into_ptr_nonempty(
        &self,
        target: *mut u8,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        debug_assert_ne!(max_messages, 0);
        let base = self.base();
        let header = unsafe { header_ptr(base, &self.layout) };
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
            let capacity_mask = self.layout.capacity_mask;
            let slots_offset = self.layout.slots_offset;
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let claim_count = available;
            copy_full_slot_records_from_slots_unchecked(
                base,
                &self.layout,
                dequeue_pos,
                target,
                claim_count,
            );
            release_claimed_sequences(
                slots_base,
                dequeue_pos,
                capacity_usize,
                capacity,
                capacity_mask,
                claim_count,
            );

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*header)
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetManyFixedInto::Loaded(claim_count)
        }
    }

    #[inline(always)]
    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base(), &self.layout) }
    }

    #[inline(always)]
    fn claim_pointers_from_base_header(
        &self,
        base: *mut u8,
        header: *mut Header,
    ) -> SpscClaimPointers {
        SpscClaimPointers {
            header: header as usize,
            payload_base: unsafe { base.add(self.layout.payload_offset) as usize },
            slots_base: unsafe { base.add(self.layout.slots_offset) as usize },
            slot_size: self.layout.slot_size,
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

impl SpscClaimedSlot<'_> {
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe {
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.slot_size);
            std::slice::from_raw_parts_mut(payload, self.ptrs.slot_size)
        }
    }

    pub fn publish(mut self, len: usize) {
        self.publish_inner(len);
    }

    fn publish_inner(&mut self, len: usize) {
        if self.published {
            return;
        }
        assert!(len <= self.ptrs.slot_size, "payload exceeds slot_size");
        unsafe {
            let slot = &*self.ptrs.slot_ptr(self.index);
            slot.len.store(len as u32, Ordering::Relaxed);
            let next_pos = self.pos + 1;
            slot.sequence.store(next_pos, Ordering::Release);
            self.ring.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.ptrs.header_ptr())
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
        }
        self.published = true;
    }
}

impl Drop for SpscClaimedSlot<'_> {
    fn drop(&mut self) {
        if !self.published {
            self.publish_inner(0);
        }
    }
}

impl SpscClaimedMessage<'_> {
    pub fn as_slice(&self) -> &[u8] {
        unsafe {
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.slot_size);
            std::slice::from_raw_parts(payload, self.len)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        unsafe {
            let slot = &*self.ptrs.slot_ptr(self.index);
            slot.sequence
                .store(self.pos + self.ptrs.capacity, Ordering::Release);
            let next_pos = self.pos + 1;
            self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*self.ptrs.header_ptr())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
        }
        self.released = true;
    }
}

impl SpscClaimedMessages<'_> {
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn as_slice(&self, offset: usize) -> &[u8] {
        assert!(offset < self.count, "claimed message offset out of range");
        let pos = self.pos + offset as u64;
        let index = ring_index(pos, self.ptrs.capacity, self.ptrs.capacity_mask);
        unsafe {
            let slot = &*self.ptrs.slot_ptr(index);
            let len = slot.len.load(Ordering::Relaxed) as usize;
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(index * self.ptrs.slot_size);
            std::slice::from_raw_parts(payload, len)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        if self.count != 0 {
            let capacity = self.ptrs.capacity as usize;
            unsafe {
                release_claimed_sequences(
                    self.ptrs.slots_base as *mut SlotMeta,
                    self.pos,
                    capacity,
                    self.ptrs.capacity,
                    self.ptrs.capacity_mask,
                    self.count,
                );
                let next_pos = self.pos + self.count as u64;
                self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
                (*self.ptrs.header_ptr())
                    .dequeue_pos
                    .value
                    .store(next_pos, Ordering::Release);
            }
        }
        self.released = true;
    }
}

impl Drop for SpscClaimedMessages<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

impl Drop for SpscClaimedMessage<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

#[inline(always)]
fn is_closed_header(header: *mut Header) -> bool {
    unsafe { (*header).closed.load(Ordering::Acquire) != 0 }
}

#[inline(always)]
unsafe fn copy_packed_records_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    payload_size: usize,
    count: usize,
) {
    debug_assert_ne!(count, 0);
    if payload_size == 0 {
        return;
    }
    unsafe {
        let slot_size = layout.slot_size;
        let capacity_usize = layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        if payload_size == slot_size {
            copy_full_slot_records_into_slots(base, layout, start_pos, source, count);
            return;
        }
        let payload_base = base.add(payload_offset);
        let mut source_ptr = source;
        let mut index = ring_index(start_pos, capacity, capacity_mask);
        for _ in 0..count {
            std::ptr::copy_nonoverlapping(
                source_ptr,
                payload_base.add(index * slot_size),
                payload_size,
            );
            source_ptr = source_ptr.add(payload_size);
            index = advance_ring_index(index, capacity_usize);
        }
    }
}

#[inline(always)]
unsafe fn copy_full_slot_records_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    let capacity_usize = layout.capacity;
    debug_assert_ne!(count, 0);
    debug_assert!(count <= capacity_usize);
    let slot_size = layout.slot_size;
    unsafe {
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        let payload_base = base.add(payload_offset);
        let start_index = ring_index(start_pos, capacity, capacity_mask);
        let first_count = count.min(capacity_usize - start_index);
        let first_bytes = first_count * slot_size;
        std::ptr::copy_nonoverlapping(
            source,
            payload_base.add(start_index * slot_size),
            first_bytes,
        );
        let second_count = count - first_count;
        if second_count > 0 {
            std::ptr::copy_nonoverlapping(
                source.add(first_bytes),
                payload_base,
                second_count * slot_size,
            );
        }
    }
}

#[inline(always)]
unsafe fn copy_packed_records_from_slots_unchecked(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    target: *mut u8,
    payload_size: usize,
    count: usize,
) {
    debug_assert_ne!(count, 0);
    if payload_size == 0 {
        return;
    }
    unsafe {
        let slot_size = layout.slot_size;
        let capacity_usize = layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        if payload_size == slot_size {
            copy_full_slot_records_from_slots_unchecked(base, layout, start_pos, target, count);
            return;
        }
        let payload_base = base.add(payload_offset);
        let mut target_ptr = target;
        let mut index = ring_index(start_pos, capacity, capacity_mask);
        for _ in 0..count {
            std::ptr::copy_nonoverlapping(
                payload_base.add(index * slot_size),
                target_ptr,
                payload_size,
            );
            target_ptr = target_ptr.add(payload_size);
            index = advance_ring_index(index, capacity_usize);
        }
    }
}

#[inline(always)]
unsafe fn copy_full_slot_records_from_slots_unchecked(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    target: *mut u8,
    count: usize,
) {
    let capacity_usize = layout.capacity;
    debug_assert_ne!(count, 0);
    debug_assert!(count <= capacity_usize);
    let slot_size = layout.slot_size;
    unsafe {
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        let payload_base = base.add(payload_offset);
        let start_index = ring_index(start_pos, capacity, capacity_mask);
        let first_count = count.min(capacity_usize - start_index);
        let first_bytes = first_count * slot_size;
        std::ptr::copy_nonoverlapping(
            payload_base.add(start_index * slot_size),
            target,
            first_bytes,
        );
        let second_count = count - first_count;
        if second_count > 0 {
            std::ptr::copy_nonoverlapping(
                payload_base,
                target.add(first_bytes),
                second_count * slot_size,
            );
        }
    }
}

#[inline(always)]
unsafe fn copy_repeated_full_slot_records_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    let capacity_usize = layout.capacity;
    debug_assert_ne!(count, 0);
    debug_assert!(count <= capacity_usize);
    let slot_size = layout.slot_size;
    unsafe {
        let capacity = capacity_usize as u64;
        let capacity_mask = layout.capacity_mask;
        let payload_offset = layout.payload_offset;
        let payload_base = base.add(payload_offset);
        let start_index = ring_index(start_pos, capacity, capacity_mask);
        let first_count = count.min(capacity_usize - start_index);
        fill_repeated_records(
            payload_base.add(start_index * slot_size),
            source,
            slot_size,
            first_count,
        );
        let second_count = count - first_count;
        if second_count > 0 {
            fill_repeated_records(payload_base, source, slot_size, second_count);
        }
    }
}

#[inline(always)]
unsafe fn publish_claimed_full_slots(
    slots_base: *mut SlotMeta,
    start_pos: u64,
    capacity_usize: usize,
    capacity: u64,
    capacity_mask: u64,
    slot_len: u32,
    count: usize,
) {
    debug_assert_ne!(count, 0);
    debug_assert!(count <= capacity_usize);
    let mut publish_sequence = start_pos + 1;
    let mut index = ring_index(start_pos, capacity, capacity_mask);
    let mut published = 0;
    unsafe {
        while count - published >= 4 {
            let slot = &*slots_base.add(index);
            slot.len.store(slot_len, Ordering::Relaxed);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.len.store(slot_len, Ordering::Relaxed);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.len.store(slot_len, Ordering::Relaxed);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.len.store(slot_len, Ordering::Relaxed);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            published += 4;
        }

        while published < count {
            let slot = &*slots_base.add(index);
            slot.len.store(slot_len, Ordering::Relaxed);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);
            published += 1;
        }
    }
}

#[inline(always)]
unsafe fn release_claimed_sequences(
    slots_base: *mut SlotMeta,
    start_pos: u64,
    capacity_usize: usize,
    capacity: u64,
    capacity_mask: u64,
    count: usize,
) {
    debug_assert_ne!(count, 0);
    debug_assert!(count <= capacity_usize);
    let mut release_sequence = start_pos + capacity;
    let mut index = ring_index(start_pos, capacity, capacity_mask);
    let mut released = 0;
    unsafe {
        while count - released >= 4 {
            let slot = &*slots_base.add(index);
            slot.sequence.store(release_sequence, Ordering::Release);
            release_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.sequence.store(release_sequence, Ordering::Release);
            release_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.sequence.store(release_sequence, Ordering::Release);
            release_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.sequence.store(release_sequence, Ordering::Release);
            release_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            released += 4;
        }

        while released < count {
            let slot = &*slots_base.add(index);
            slot.sequence.store(release_sequence, Ordering::Release);
            release_sequence += 1;
            index = advance_ring_index(index, capacity_usize);
            released += 1;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spsc_receive_size_prescan_only_needed_for_narrow_targets() {
        assert!(!needs_payload_size_prescan(64, 64));
        assert!(!needs_payload_size_prescan(128, 64));
        assert!(needs_payload_size_prescan(63, 64));
    }

    #[test]
    fn spsc_ring_wraparound_preserves_fifo_order() {
        let ring = SpscRing::create(2, 16).expect("ring");
        assert!(matches!(ring.try_put(b"a"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"bb"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"ccc"), TryPut::Full));

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"a"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }

        assert!(matches!(ring.try_put(b"ccc"), TryPut::Stored));

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"bb"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"ccc"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        assert!(matches!(ring.try_get(), TryGet::Empty));
    }

    #[test]
    fn spsc_ring_exposes_single_message_raw_pointer_send_path() {
        let _method: unsafe fn(&SpscRing, *const u8, usize) -> TryPut = SpscRing::try_put_from_ptr;
    }

    #[test]
    fn spsc_bulk_put_from_ptr_preserves_fifo_order() {
        let ring = SpscRing::create(4, 4).expect("ring");
        let packed = *b"aabbcc";

        let stored = unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 2, 3) };
        assert!(matches!(stored, TryPutMany::Stored(3)));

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
    fn spsc_bulk_get_into_ptr_drains_ready_messages_and_keeps_remaining_fifo() {
        let ring = SpscRing::create(4, 4).expect("ring");
        assert!(matches!(ring.try_put(b"aa"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"bb"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"cc"), TryPut::Stored));
        let mut buffer = [0_u8; 8];

        let loaded = unsafe { ring.try_get_many_into_ptr(buffer.as_mut_ptr(), 4, 2) };
        assert!(matches!(loaded, TryGetMany::Loaded(2)));
        assert_eq!(&buffer[..4], b"aa\0\0");
        assert_eq!(&buffer[4..], b"bb\0\0");

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"cc"),
            TryGet::Empty => panic!("expected remaining message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn spsc_bulk_fixed_get_into_ptr_unchecked_copies_fixed_records() {
        let ring = SpscRing::create(4, 4).expect("ring");
        let packed = *b"aabbcc";
        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 2, 3) },
            TryPutMany::Stored(3)
        ));
        let mut buffer = [0_u8; 4];

        let loaded =
            unsafe { ring.try_get_many_fixed_into_ptr_unchecked(buffer.as_mut_ptr(), 2, 2) };
        assert!(matches!(loaded, TryGetManyFixedInto::Loaded(2)));
        assert_eq!(&buffer, b"aabb");

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"cc"),
            TryGet::Empty => panic!("expected remaining message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn spsc_packed_copy_helpers_handle_wraparound() {
        let layout = Layout::new(4, 2).expect("layout");
        let mut memory = vec![0_u8; layout.total_len];
        let packed = *b"aabbcc";
        let mut out = [0_u8; 6];

        unsafe {
            copy_packed_records_into_slots(memory.as_mut_ptr(), &layout, 3, packed.as_ptr(), 2, 3);
        }

        assert_eq!(payload_bytes(&mut memory, &layout, 3), b"aa");
        assert_eq!(payload_bytes(&mut memory, &layout, 0), b"bb");
        assert_eq!(payload_bytes(&mut memory, &layout, 1), b"cc");

        unsafe {
            copy_packed_records_from_slots_unchecked(
                memory.as_mut_ptr(),
                &layout,
                3,
                out.as_mut_ptr(),
                2,
                3,
            );
        }

        assert_eq!(&out, b"aabbcc");
    }

    #[test]
    fn spsc_full_slot_copy_helpers_handle_wraparound() {
        let layout = Layout::new(4, 2).expect("layout");
        let mut memory = vec![0_u8; layout.total_len];
        let packed = *b"aabbccdd";
        let mut out = [0_u8; 8];

        unsafe {
            copy_full_slot_records_into_slots(memory.as_mut_ptr(), &layout, 3, packed.as_ptr(), 4);
            copy_full_slot_records_from_slots_unchecked(
                memory.as_mut_ptr(),
                &layout,
                3,
                out.as_mut_ptr(),
                4,
            );
        }

        assert_eq!(&out, b"aabbccdd");
    }

    #[test]
    fn spsc_repeated_full_slot_copy_helper_handles_wraparound() {
        let layout = Layout::new(4, 2).expect("layout");
        let mut memory = vec![0_u8; layout.total_len];
        let record = *b"xy";
        let mut out = [0_u8; 8];

        unsafe {
            copy_repeated_full_slot_records_into_slots(
                memory.as_mut_ptr(),
                &layout,
                3,
                record.as_ptr(),
                4,
            );
            copy_full_slot_records_from_slots_unchecked(
                memory.as_mut_ptr(),
                &layout,
                3,
                out.as_mut_ptr(),
                4,
            );
        }

        assert_eq!(&out, b"xyxyxyxy");
    }

    #[test]
    fn spsc_ring_exposes_full_slot_batch_send_paths() {
        let _method: unsafe fn(&SpscRing, *const u8, usize) -> TryPutMany =
            SpscRing::try_put_many_full_slots_from_ptr;
        let _array_method: unsafe fn(&SpscRing, *const usize, usize) -> TryPutMany =
            SpscRing::try_put_many_full_slots_from_ptr_array;
    }

    #[test]
    fn spsc_ring_exposes_repeated_full_slot_batch_send_path() {
        let _method: unsafe fn(&SpscRing, *const u8, usize) -> TryPutMany =
            SpscRing::try_put_many_repeated_full_slots_from_ptr;
    }

    #[test]
    fn spsc_ring_exposes_full_stride_batch_receive_paths() {
        let _count: unsafe fn(&SpscRing, *mut u8, usize) -> TryGetManyFixedInto =
            SpscRing::try_get_many_full_stride_into_ptr;
        let _lengths: unsafe fn(&SpscRing, *mut u8, *mut usize, usize) -> TryGetManyFixedInto =
            SpscRing::try_get_many_full_stride_into_ptr_with_lengths;
        let _u64_lengths: unsafe fn(&SpscRing, *mut u8, *mut u64, usize) -> TryGetManyFixedInto =
            SpscRing::try_get_many_full_stride_into_ptr_with_u64_lengths;
    }

    #[test]
    fn spsc_ring_exposes_u64_length_batch_receive_path() {
        let _method: unsafe fn(&SpscRing, *mut u8, usize, *mut u64, usize) -> TryGetMany =
            SpscRing::try_get_many_into_ptr_with_u64_lengths;
    }

    fn payload_bytes<'a>(memory: &'a mut [u8], layout: &Layout, index: usize) -> &'a [u8] {
        unsafe {
            let ptr = payload_ptr(memory.as_mut_ptr(), layout, index);
            std::slice::from_raw_parts(ptr, layout.slot_size)
        }
    }

    #[test]
    fn spsc_full_slot_batch_paths_use_cached_cursor_availability() {
        let ring = SpscRing::create(4, 2).expect("ring");
        let packed = *b"aabbccdd";

        assert!(matches!(
            unsafe { ring.try_put_many_full_slots_from_ptr(packed.as_ptr(), 4) },
            TryPutMany::Stored(4)
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 0);

        assert!(matches!(
            unsafe { ring.try_put_many_full_slots_from_ptr(packed.as_ptr(), 1) },
            TryPutMany::Full
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 1);

        let mut first = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_full_slots_into_ptr(first.as_mut_ptr(), 2) },
            TryGetManyFixedInto::Loaded(2)
        ));
        assert_eq!(&first, b"aabb");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut second = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_full_slots_into_ptr(second.as_mut_ptr(), 2) },
            TryGetManyFixedInto::Loaded(2)
        ));
        assert_eq!(&second, b"ccdd");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut empty = [0_u8; 2];
        assert!(matches!(
            unsafe { ring.try_get_many_full_slots_into_ptr(empty.as_mut_ptr(), 1) },
            TryGetManyFixedInto::Empty
        ));
        assert_eq!(ring.test_enqueue_refresh_count(), 2);

        assert!(matches!(
            unsafe { ring.try_put_many_full_slots_from_ptr(packed.as_ptr(), 1) },
            TryPutMany::Stored(1)
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 2);
    }

    #[test]
    fn spsc_fixed_unchecked_batch_paths_use_cached_cursor_availability() {
        let ring = SpscRing::create(4, 2).expect("ring");
        let packed = *b"aabbccdd";

        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 2, 4) },
            TryPutMany::Stored(4)
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 0);

        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 2, 1) },
            TryPutMany::Full
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 1);

        let mut first = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_fixed_into_ptr_unchecked(first.as_mut_ptr(), 2, 2) },
            TryGetManyFixedInto::Loaded(2)
        ));
        assert_eq!(&first, b"aabb");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut second = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_fixed_into_ptr_unchecked(second.as_mut_ptr(), 2, 2) },
            TryGetManyFixedInto::Loaded(2)
        ));
        assert_eq!(&second, b"ccdd");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut empty = [0_u8; 2];
        assert!(matches!(
            unsafe { ring.try_get_many_fixed_into_ptr_unchecked(empty.as_mut_ptr(), 2, 1) },
            TryGetManyFixedInto::Empty
        ));
        assert_eq!(ring.test_enqueue_refresh_count(), 2);

        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 2, 1) },
            TryPutMany::Stored(1)
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 2);
    }

    #[test]
    fn spsc_variable_batch_paths_use_cached_cursor_availability() {
        let ring = SpscRing::create(4, 4).expect("ring");
        let first = *b"a";
        let second = *b"bb";
        let third = *b"ccc";
        let fourth = *b"dddd";
        let payloads = [
            SpscBatchPayload {
                ptr: first.as_ptr() as usize,
                len: 1,
            },
            SpscBatchPayload {
                ptr: second.as_ptr() as usize,
                len: 2,
            },
            SpscBatchPayload {
                ptr: third.as_ptr() as usize,
                len: 3,
            },
            SpscBatchPayload {
                ptr: fourth.as_ptr() as usize,
                len: 4,
            },
        ];

        assert!(matches!(
            unsafe { ring.try_put_many_from_payloads(payloads.as_ptr(), payloads.len()) },
            TryPutMany::Stored(4)
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 0);

        assert!(matches!(
            unsafe { ring.try_put_many_from_payloads(payloads.as_ptr(), 1) },
            TryPutMany::Full
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 1);

        let mut first_batch = [0_u8; 8];
        assert!(matches!(
            unsafe { ring.try_get_many_into_ptr(first_batch.as_mut_ptr(), 4, 2) },
            TryGetMany::Loaded(2)
        ));
        assert_eq!(&first_batch[..4], b"a\0\0\0");
        assert_eq!(&first_batch[4..], b"bb\0\0");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut second_batch = [0_u8; 8];
        assert!(matches!(
            unsafe { ring.try_get_many_into_ptr(second_batch.as_mut_ptr(), 4, 2) },
            TryGetMany::Loaded(2)
        ));
        assert_eq!(&second_batch[..4], b"ccc\0");
        assert_eq!(&second_batch[4..], b"dddd");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut empty = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_into_ptr(empty.as_mut_ptr(), 4, 1) },
            TryGetMany::Empty
        ));
        assert_eq!(ring.test_enqueue_refresh_count(), 2);
    }

    #[test]
    fn spsc_get_many_into_with_lengths_batches_payloads_and_lengths() {
        let ring = SpscRing::create(4, 4).expect("ring");
        let first = *b"a";
        let second = *b"bb";
        let third = *b"ccc";
        let payloads = [
            SpscBatchPayload {
                ptr: first.as_ptr() as usize,
                len: 1,
            },
            SpscBatchPayload {
                ptr: second.as_ptr() as usize,
                len: 2,
            },
            SpscBatchPayload {
                ptr: third.as_ptr() as usize,
                len: 3,
            },
        ];
        assert!(matches!(
            unsafe { ring.try_put_many_from_payloads(payloads.as_ptr(), payloads.len()) },
            TryPutMany::Stored(3)
        ));

        let mut target = [0_u8; 12];
        let mut lengths = [0_usize; 3];
        assert!(matches!(
            unsafe {
                ring.try_get_many_into_ptr_with_lengths(
                    target.as_mut_ptr(),
                    4,
                    lengths.as_mut_ptr(),
                    3,
                )
            },
            TryGetMany::Loaded(3)
        ));

        assert_eq!(&lengths, &[1, 2, 3]);
        assert_eq!(&target[..4], b"a\0\0\0");
        assert_eq!(&target[4..8], b"bb\0\0");
        assert_eq!(&target[8..], b"ccc\0");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);
    }

    #[test]
    fn spsc_repeated_batch_put_uses_cached_cursor_availability() {
        let ring = SpscRing::create(4, 4).expect("ring");
        let payload = *b"xy";

        assert!(matches!(
            unsafe { ring.try_put_many_repeated_from_ptr(payload.as_ptr(), 2, 4) },
            TryPutMany::Stored(4)
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 0);

        assert!(matches!(
            unsafe { ring.try_put_many_repeated_from_ptr(payload.as_ptr(), 2, 1) },
            TryPutMany::Full
        ));
        assert_eq!(ring.test_dequeue_refresh_count(), 1);
    }

    #[test]
    fn spsc_claimed_get_many_uses_cached_cursor_availability() {
        let ring = SpscRing::create(4, 4).expect("ring");
        let packed = *b"aabbccdd";
        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(packed.as_ptr(), 2, 4) },
            TryPutMany::Stored(4)
        ));

        {
            let claim = match ring.try_get_many_claim(2) {
                SpscTryGetManyClaim::Loaded(claim) => claim,
                SpscTryGetManyClaim::Empty => panic!("expected first claim"),
                SpscTryGetManyClaim::Closed => panic!("queue should be open"),
            };
            assert_eq!(claim.len(), 2);
            assert_eq!(claim.as_slice(0), b"aa");
            assert_eq!(claim.as_slice(1), b"bb");
            assert_eq!(ring.test_enqueue_refresh_count(), 1);
        }

        {
            let claim = match ring.try_get_many_claim(2) {
                SpscTryGetManyClaim::Loaded(claim) => claim,
                SpscTryGetManyClaim::Empty => panic!("expected second claim"),
                SpscTryGetManyClaim::Closed => panic!("queue should be open"),
            };
            assert_eq!(claim.len(), 2);
            assert_eq!(claim.as_slice(0), b"cc");
            assert_eq!(claim.as_slice(1), b"dd");
            assert_eq!(ring.test_enqueue_refresh_count(), 1);
        }

        assert!(matches!(
            ring.try_get_many_claim(1),
            SpscTryGetManyClaim::Empty
        ));
        assert_eq!(ring.test_enqueue_refresh_count(), 2);
    }

    #[test]
    fn spsc_bulk_repeated_put_publishes_variable_length_payloads_with_wraparound() {
        let ring = SpscRing::create(3, 4).expect("ring");
        assert!(matches!(ring.try_put(b"aa"), TryPut::Stored));
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"aa"),
            TryGet::Empty => panic!("expected warmup message"),
            TryGet::Closed => panic!("queue should be open"),
        }

        let payload = *b"xy";
        assert!(matches!(
            unsafe { ring.try_put_many_repeated_from_ptr(payload.as_ptr(), 2, 3) },
            TryPutMany::Stored(3)
        ));

        for _ in 0..3 {
            match ring.try_get() {
                TryGet::Loaded(data) => assert_eq!(data, b"xy"),
                TryGet::Empty => panic!("expected repeated message"),
                TryGet::Closed => panic!("queue should be open"),
            }
        }
        assert!(matches!(ring.try_get(), TryGet::Empty));
    }

    #[test]
    fn spsc_bulk_put_from_payloads_preserves_variable_lengths() {
        let ring = SpscRing::create(4, 4).expect("ring");
        let first = *b"a";
        let second = *b"bb";
        let third = *b"ccc";
        let payloads = [
            SpscBatchPayload {
                ptr: first.as_ptr() as usize,
                len: 1,
            },
            SpscBatchPayload {
                ptr: second.as_ptr() as usize,
                len: 2,
            },
            SpscBatchPayload {
                ptr: third.as_ptr() as usize,
                len: 3,
            },
        ];

        assert!(matches!(
            unsafe { ring.try_put_many_from_payloads(payloads.as_ptr(), payloads.len()) },
            TryPutMany::Stored(3)
        ));

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"a"),
            TryGet::Empty => panic!("expected first message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"bb"),
            TryGet::Empty => panic!("expected second message"),
            TryGet::Closed => panic!("queue should be open"),
        }
        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"ccc"),
            TryGet::Empty => panic!("expected third message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn spsc_claimed_get_many_releases_records_together() {
        let ring = SpscRing::create(3, 4).expect("ring");
        let payloads = *b"aabbcc";
        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(payloads.as_ptr(), 2, 3) },
            TryPutMany::Stored(3)
        ));

        let claim = match ring.try_get_many_claim(2) {
            SpscTryGetManyClaim::Loaded(claim) => claim,
            SpscTryGetManyClaim::Empty => panic!("expected messages"),
            SpscTryGetManyClaim::Closed => panic!("queue should be open"),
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
