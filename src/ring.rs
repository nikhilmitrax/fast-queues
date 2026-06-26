use crate::layout::{
    advance_ring_index, header_ptr, payload_ptr, power_of_two_capacity_mask, ring_index,
    validate_header, Header, Layout, SlotMeta,
};
use crate::shared_memory::SharedMemory;
use std::mem::size_of;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

const WAIT_SPIN_ITERATIONS: u32 = 64;
const WAIT_YIELD_ITERATIONS: u32 = 128;
const WAIT_PARK: Duration = Duration::from_micros(1);

pub enum TryPut {
    Stored,
    Full,
    Closed,
}

pub enum TryPutMany {
    Stored(usize),
    Full,
    Closed,
}

pub enum TryPutClaim<'a> {
    Claimed(ClaimedSlot<'a>),
    Full,
    Closed,
}

pub enum TryGet {
    Loaded(Vec<u8>),
    Empty,
    Closed,
}

pub enum TryGetMany {
    Loaded(usize),
    Empty,
    Closed,
    PayloadTooLarge(usize),
}

pub enum TryGetManyFixedInto {
    Loaded(usize),
    Empty,
    Closed,
}

pub enum TryGetInto {
    Loaded(usize),
    Empty,
    Closed,
    PayloadTooLarge(usize),
}

pub enum TryGetFixedInto {
    Loaded(usize),
    Empty,
    Closed,
}

pub enum TryGetClaim<'a> {
    Loaded(ClaimedMessage<'a>),
    Empty,
    Closed,
}

pub enum TryGetFixedClaim<'a> {
    Loaded(FixedClaimedMessage<'a>),
    Empty,
    Closed,
}

pub enum TryGetManyClaim<'a> {
    Loaded(ClaimedMessages<'a>),
    Empty,
    Closed,
}

pub enum TryGetManyFixedClaim<'a> {
    Loaded(FixedClaimedMessages<'a>),
    Empty,
    Closed,
}

#[derive(Clone, Copy)]
pub struct SharedBatchPayload {
    pub ptr: usize,
    pub len: usize,
}

#[derive(Clone, Copy)]
struct ClaimPointers {
    payload_base: usize,
    slots_base: usize,
    slot_size: usize,
    capacity: u64,
    capacity_mask: u64,
}

impl ClaimPointers {
    #[inline(always)]
    fn payload_base_ptr(self) -> *mut u8 {
        self.payload_base as *mut u8
    }

    #[inline(always)]
    fn slot_ptr(self, index: usize) -> *mut SlotMeta {
        unsafe { (self.slots_base as *mut SlotMeta).add(index) }
    }
}

pub struct ClaimedMessage<'a> {
    _ring: &'a SharedRing,
    ptrs: ClaimPointers,
    index: usize,
    pos: u64,
    len: usize,
    released: bool,
}

pub struct FixedClaimedMessage<'a> {
    _ring: &'a SharedRing,
    ptrs: ClaimPointers,
    index: usize,
    pos: u64,
    released: bool,
}

pub struct ClaimedSlot<'a> {
    _ring: &'a SharedRing,
    ptrs: ClaimPointers,
    index: usize,
    pos: u64,
    published: bool,
}

pub struct ClaimedMessages<'a> {
    _ring: &'a SharedRing,
    ptrs: ClaimPointers,
    pos: u64,
    count: usize,
    released: bool,
}

pub struct FixedClaimedMessages<'a> {
    _ring: &'a SharedRing,
    ptrs: ClaimPointers,
    pos: u64,
    count: usize,
    released: bool,
}

pub struct SharedRing {
    memory: SharedMemory,
    layout: Layout,
}

unsafe impl Send for SharedRing {}
unsafe impl Sync for SharedRing {}

#[inline(always)]
fn needs_payload_size_prescan(target_stride: usize, slot_size: usize) -> bool {
    target_stride < slot_size
}

impl SharedRing {
    pub fn create(capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = Layout::new(capacity, slot_size)?;
        let memory = SharedMemory::create(layout.total_len)?;
        unsafe {
            crate::layout::initialize_region(memory.as_mut_slice().as_mut_ptr(), &layout);
        }
        Ok(Self { memory, layout })
    }

    pub fn open(name: &str, capacity: usize, slot_size: usize) -> Result<Self, String> {
        let layout = Layout::new(capacity, slot_size)?;
        let memory = SharedMemory::open(name, layout.total_len)?;
        unsafe {
            validate_header(
                &*header_ptr(memory.as_mut_slice().as_mut_ptr(), &layout),
                &layout,
            )?;
        }
        Ok(Self { memory, layout })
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
            TryPutClaim::Claimed(claim) => claim,
            TryPutClaim::Full => return TryPut::Full,
            TryPutClaim::Closed => return TryPut::Closed,
        };
        claim.as_mut_slice()[..data.len()].copy_from_slice(data);
        claim.publish(data.len());
        TryPut::Stored
    }

    pub unsafe fn try_put_from_ptr(&self, source: *const u8, payload_size: usize) -> TryPut {
        let slot_size = self.layout.slot_size;
        assert!(payload_size <= slot_size, "payload exceeds slot_size");
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPut::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPut::Full;
                    }
                }
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - pos as i64;
                if diff == 0 {
                    if header
                        .enqueue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_err()
                    {
                        continue;
                    }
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
                    slot.sequence.store(pos + 1, Ordering::Release);
                    return TryPut::Stored;
                } else if diff < 0 {
                    return TryPut::Full;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    pub unsafe fn try_put_full_slot_from_ptr(&self, source: *const u8) -> TryPut {
        let slot_size = self.layout.slot_size;
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let payload_offset = self.layout.payload_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPut::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPut::Full;
                    }
                }
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - pos as i64;
                if diff == 0 {
                    if header
                        .enqueue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_err()
                    {
                        continue;
                    }
                    std::ptr::copy_nonoverlapping(
                        source,
                        payload_base.add(index * slot_size),
                        slot_size,
                    );
                    slot.len.store(slot_size as u32, Ordering::Relaxed);
                    slot.sequence.store(pos + 1, Ordering::Release);
                    return TryPut::Stored;
                } else if diff < 0 {
                    return TryPut::Full;
                } else {
                    std::hint::spin_loop();
                }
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
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                if payload_size == 0 {
                    publish_claimed_full_slots(
                        slots_base,
                        pos,
                        capacity_usize,
                        capacity,
                        capacity_mask,
                        payload_size as u32,
                        claim_count,
                    );
                } else {
                    let payload_offset = self.layout.payload_offset;
                    let payload_base = base.add(payload_offset);
                    let mut publish_sequence = pos + 1;
                    let mut index = ring_index(pos, capacity, capacity_mask);
                    let mut source_ptr = source;
                    for _ in 0..claim_count {
                        let slot = &*slots_base.add(index);
                        std::ptr::copy_nonoverlapping(
                            source_ptr,
                            payload_base.add(index * slot_size),
                            payload_size,
                        );
                        source_ptr = source_ptr.add(payload_size);
                        slot.len.store(payload_size as u32, Ordering::Relaxed);
                        slot.sequence.store(publish_sequence, Ordering::Release);
                        publish_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    }
                }
                return TryPutMany::Stored(claim_count);
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                copy_full_slot_records_into_slots(base, &self.layout, pos, source, claim_count);
                publish_claimed_full_slots(
                    slots_base,
                    pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    slot_size as u32,
                    claim_count,
                );
                return TryPutMany::Stored(claim_count);
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let payload_offset = self.layout.payload_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let mut publish_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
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
                            pos,
                            first_source,
                            prefix_count,
                        );
                        publish_claimed_full_slots(
                            slots_base,
                            pos,
                            capacity_usize,
                            capacity,
                            capacity_mask,
                            slot_size as u32,
                            prefix_count,
                        );
                        publish_sequence += prefix_count as u64;
                        index = ring_index(pos + prefix_count as u64, capacity, capacity_mask);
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

                    let target0 = payload_base.add(index * slot_size);
                    index = advance_ring_index(index, capacity_usize);
                    let target1 = payload_base.add(index * slot_size);
                    index = advance_ring_index(index, capacity_usize);
                    let target2 = payload_base.add(index * slot_size);
                    index = advance_ring_index(index, capacity_usize);
                    let target3 = payload_base.add(index * slot_size);
                    index = advance_ring_index(index, capacity_usize);

                    std::ptr::copy_nonoverlapping(source0, target0, slot_size);
                    std::ptr::copy_nonoverlapping(source1, target1, slot_size);
                    std::ptr::copy_nonoverlapping(source2, target2, slot_size);
                    std::ptr::copy_nonoverlapping(source3, target3, slot_size);

                    publish_claimed_full_slots(
                        slots_base,
                        pos + copied as u64,
                        capacity_usize,
                        capacity,
                        capacity_mask,
                        slot_size as u32,
                        4,
                    );
                    publish_sequence += 4;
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
                return TryPutMany::Stored(claim_count);
            }
        }
    }

    pub unsafe fn try_put_many_from_payloads(
        &self,
        payloads: *const SharedBatchPayload,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_from_payloads_nonempty(payloads, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_from_payloads_nonempty(
        &self,
        payloads: *const SharedBatchPayload,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut payloads_ptr = payloads;
                let mut publish_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                for _ in 0..claim_count {
                    let slot = &*slots_base.add(index);
                    let payload = payloads_ptr.read();
                    payloads_ptr = payloads_ptr.add(1);
                    if payload.len > 0 {
                        let target = payload_base.add(index * slot_size);
                        std::ptr::copy_nonoverlapping(
                            payload.ptr as *const u8,
                            target,
                            payload.len,
                        );
                    }
                    slot.len.store(payload.len as u32, Ordering::Relaxed);
                    slot.sequence.store(publish_sequence, Ordering::Release);
                    publish_sequence += 1;
                    index = advance_ring_index(index, capacity_usize);
                }
                return TryPutMany::Stored(claim_count);
            }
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
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                if payload_size == 0 {
                    publish_claimed_full_slots(
                        slots_base,
                        pos,
                        capacity_usize,
                        capacity,
                        capacity_mask,
                        payload_size as u32,
                        claim_count,
                    );
                } else {
                    let payload_offset = self.layout.payload_offset;
                    let payload_base = base.add(payload_offset);
                    let mut publish_sequence = pos + 1;
                    let mut index = ring_index(pos, capacity, capacity_mask);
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
                return TryPutMany::Stored(claim_count);
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                copy_repeated_full_slot_records_into_slots(
                    base,
                    &self.layout,
                    pos,
                    source,
                    claim_count,
                );
                publish_claimed_full_slots(
                    slots_base,
                    pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    slot_size as u32,
                    claim_count,
                );
                return TryPutMany::Stored(claim_count);
            }
        }
    }

    pub unsafe fn try_put_many_fixed_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_fixed_from_ptr_nonempty(source, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_fixed_from_ptr_nonempty(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                copy_fixed_records_into_slots(base, &self.layout, pos, source, claim_count);
                publish_claimed_sequences(
                    slots_base,
                    pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    claim_count,
                );
                return TryPutMany::Stored(claim_count);
            }
        }
    }

    pub unsafe fn try_put_many_fixed_repeated_from_ptr(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_fixed_repeated_from_ptr_nonempty(source, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_fixed_repeated_from_ptr_nonempty(
        &self,
        source: *const u8,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                copy_repeated_fixed_records_into_slots(
                    base,
                    &self.layout,
                    pos,
                    source,
                    claim_count,
                );
                publish_claimed_sequences(
                    slots_base,
                    pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    claim_count,
                );
                return TryPutMany::Stored(claim_count);
            }
        }
    }

    pub unsafe fn try_put_fixed_from_ptr(&self, source: *const u8) -> TryPut {
        let slot_size = self.layout.slot_size;
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let payload_offset = self.layout.payload_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPut::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPut::Full;
                    }
                }
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - pos as i64;
                if diff == 0 {
                    if header
                        .enqueue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_err()
                    {
                        continue;
                    }
                    std::ptr::copy_nonoverlapping(
                        source,
                        payload_base.add(index * slot_size),
                        slot_size,
                    );
                    slot.sequence.store(pos + 1, Ordering::Release);
                    return TryPut::Stored;
                } else if diff < 0 {
                    return TryPut::Full;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    pub unsafe fn try_put_many_fixed_from_ptr_array(
        &self,
        sources: *const usize,
        max_messages: usize,
    ) -> TryPutMany {
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        unsafe { self.try_put_many_fixed_from_ptr_array_nonempty(sources, max_messages) }
    }

    pub(crate) unsafe fn try_put_many_fixed_from_ptr_array_nonempty(
        &self,
        sources: *const usize,
        max_messages: usize,
    ) -> TryPutMany {
        debug_assert_ne!(max_messages, 0);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryPutMany::Full;
                }
                let next_pos = current;
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                copy_fixed_records_from_ptr_array(base, &self.layout, pos, sources, claim_count);
                publish_claimed_sequences(
                    slots_base,
                    pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    claim_count,
                );
                return TryPutMany::Stored(claim_count);
            }
        }
    }

    pub fn try_claim_put(&self) -> TryPutClaim<'_> {
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryPutClaim::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutClaim::Full;
                    }
                }
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - pos as i64;
                if diff == 0 {
                    if header
                        .enqueue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        return TryPutClaim::Claimed(ClaimedSlot {
                            _ring: self,
                            ptrs: self.claim_pointers_from_base(base),
                            index,
                            pos,
                            published: false,
                        });
                    }
                } else if diff < 0 {
                    return TryPutClaim::Full;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    pub fn try_get(&self) -> TryGet {
        let slot_size = self.layout.slot_size;
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let payload_offset = self.layout.payload_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGet::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - (pos + 1) as i64;
                if diff == 0 {
                    if header
                        .dequeue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        let len = slot.len.load(Ordering::Relaxed) as usize;
                        let mut out = vec![0_u8; len];
                        if len > 0 {
                            let payload = payload_base.add(index * slot_size);
                            std::ptr::copy_nonoverlapping(payload, out.as_mut_ptr(), len);
                        }
                        slot.sequence.store(pos + capacity, Ordering::Release);
                        return TryGet::Loaded(out);
                    }
                } else if diff < 0 {
                    return TryGet::Empty;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        if check_payload_size {
                            let len = slot.len.load(Ordering::Relaxed) as usize;
                            if len > target_stride {
                                if claim_count == 0 {
                                    return TryGetMany::PayloadTooLarge(len);
                                }
                                break;
                            }
                        }
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetMany::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut target_ptr = target;
                let mut release_sequence = pos + capacity;
                let mut index = ring_index(pos, capacity, capacity_mask);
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
                return TryGetMany::Loaded(claim_count);
            }
        }
    }

    pub unsafe fn try_get_into_ptr(&self, target: *mut u8, target_stride: usize) -> TryGetInto {
        let slot_size = self.layout.slot_size;
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - (pos + 1) as i64;
                if diff == 0 {
                    let checked_len = if check_payload_size {
                        let len = slot.len.load(Ordering::Relaxed) as usize;
                        if len > target_stride {
                            return TryGetInto::PayloadTooLarge(len);
                        }
                        len
                    } else {
                        0
                    };
                    if header
                        .dequeue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_err()
                    {
                        continue;
                    }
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
                    slot.sequence.store(pos + capacity, Ordering::Release);
                    return TryGetInto::Loaded(len);
                } else if diff < 0 {
                    return TryGetInto::Empty;
                } else {
                    std::hint::spin_loop();
                }
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        if check_payload_size {
                            let len = slot.len.load(Ordering::Relaxed) as usize;
                            if len > target_stride {
                                if claim_count == 0 {
                                    return TryGetMany::PayloadTooLarge(len);
                                }
                                break;
                            }
                        }
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetMany::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut target_ptr = target;
                let mut lengths_ptr = lengths;
                let mut release_sequence = pos + capacity;
                let mut index = ring_index(pos, capacity, capacity_mask);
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
                return TryGetMany::Loaded(claim_count);
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetMany::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        if check_payload_size {
                            let len = slot.len.load(Ordering::Relaxed) as usize;
                            if len > target_stride {
                                if claim_count == 0 {
                                    return TryGetMany::PayloadTooLarge(len);
                                }
                                break;
                            }
                        }
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetMany::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut target_ptr = target;
                let mut lengths_ptr = lengths as *mut u8;
                let mut release_sequence = pos + capacity;
                let mut index = ring_index(pos, capacity, capacity_mask);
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
                return TryGetMany::Loaded(claim_count);
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetManyFixedInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetManyFixedInto::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut target_ptr = target;
                let mut release_sequence = pos + capacity;
                let mut index = ring_index(pos, capacity, capacity_mask);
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
                return TryGetManyFixedInto::Loaded(claim_count);
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetManyFixedInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetManyFixedInto::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut target_ptr = target;
                let mut lengths_ptr = lengths;
                let mut release_sequence = pos + capacity;
                let mut index = ring_index(pos, capacity, capacity_mask);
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
                return TryGetManyFixedInto::Loaded(claim_count);
            }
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
        let slot_size = self.layout.slot_size;
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetManyFixedInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetManyFixedInto::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                let payload_offset = self.layout.payload_offset;
                let payload_base = base.add(payload_offset);
                let mut target_ptr = target;
                let mut lengths_ptr = lengths as *mut u8;
                let mut release_sequence = pos + capacity;
                let mut index = ring_index(pos, capacity, capacity_mask);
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
                return TryGetManyFixedInto::Loaded(claim_count);
            }
        }
    }

    pub unsafe fn try_get_many_fixed_into_ptr_unchecked(
        &self,
        target: *mut u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryGetManyFixedInto {
        let slot_size = self.layout.slot_size;
        assert!(payload_size <= slot_size, "payload exceeds slot_size");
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
        let slot_size = self.layout.slot_size;
        debug_assert!(payload_size <= slot_size);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetManyFixedInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetManyFixedInto::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                copy_packed_records_from_slots_unchecked(
                    base,
                    &self.layout,
                    pos,
                    target,
                    payload_size,
                    claim_count,
                );
                release_claimed_sequences(
                    slots_base,
                    pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    claim_count,
                );
                return TryGetManyFixedInto::Loaded(claim_count);
            }
        }
    }

    pub unsafe fn try_get_fixed_into_ptr_unchecked(
        &self,
        target: *mut u8,
        payload_size: usize,
    ) -> TryGetFixedInto {
        let slot_size = self.layout.slot_size;
        assert!(payload_size <= slot_size, "payload exceeds slot_size");
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let payload_offset = self.layout.payload_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetFixedInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - (pos + 1) as i64;
                if diff == 0 {
                    if header
                        .dequeue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_err()
                    {
                        continue;
                    }
                    if payload_size > 0 {
                        let payload = payload_base.add(index * slot_size);
                        std::ptr::copy_nonoverlapping(payload, target, payload_size);
                    }
                    slot.sequence.store(pos + capacity, Ordering::Release);
                    return TryGetFixedInto::Loaded(payload_size);
                } else if diff < 0 {
                    return TryGetFixedInto::Empty;
                } else {
                    std::hint::spin_loop();
                }
            }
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
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetManyFixedInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetManyFixedInto::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                copy_full_slot_records_from_slots_unchecked(
                    base,
                    &self.layout,
                    pos,
                    target,
                    claim_count,
                );
                release_claimed_sequences(
                    slots_base,
                    pos,
                    capacity_usize,
                    capacity,
                    capacity_mask,
                    claim_count,
                );
                return TryGetManyFixedInto::Loaded(claim_count);
            }
        }
    }

    pub unsafe fn try_get_fixed_into_ptr(&self, target: *mut u8) -> TryGetFixedInto {
        let slot_size = self.layout.slot_size;
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let payload_offset = self.layout.payload_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetFixedInto::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            let payload_base = base.add(payload_offset);
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - (pos + 1) as i64;
                if diff == 0 {
                    if header
                        .dequeue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_err()
                    {
                        continue;
                    }
                    let payload = payload_base.add(index * slot_size);
                    std::ptr::copy_nonoverlapping(payload, target, slot_size);
                    slot.sequence.store(pos + capacity, Ordering::Release);
                    return TryGetFixedInto::Loaded(slot_size);
                } else if diff < 0 {
                    return TryGetFixedInto::Empty;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    pub fn try_get_claim(&self) -> TryGetClaim<'_> {
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetClaim::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - (pos + 1) as i64;
                if diff == 0 {
                    if header
                        .dequeue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        let len = slot.len.load(Ordering::Relaxed) as usize;
                        return TryGetClaim::Loaded(ClaimedMessage {
                            _ring: self,
                            ptrs: self.claim_pointers_from_base(base),
                            index,
                            pos,
                            len,
                            released: false,
                        });
                    }
                } else if diff < 0 {
                    return TryGetClaim::Empty;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    pub fn try_get_many_claim(&self, max_messages: usize) -> TryGetManyClaim<'_> {
        if max_messages == 0 {
            return TryGetManyClaim::Loaded(ClaimedMessages {
                _ring: self,
                ptrs: self.claim_pointers(),
                pos: 0,
                count: 0,
                released: false,
            });
        }
        self.try_get_many_claim_nonempty(max_messages)
    }

    pub(crate) fn try_get_many_claim_nonempty(&self, max_messages: usize) -> TryGetManyClaim<'_> {
        debug_assert_ne!(max_messages, 0);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetManyClaim::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetManyClaim::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                return TryGetManyClaim::Loaded(ClaimedMessages {
                    _ring: self,
                    ptrs: self.claim_pointers_from_base(base),
                    pos,
                    count: claim_count,
                    released: false,
                });
            }
        }
    }

    pub fn try_get_fixed_claim(&self) -> TryGetFixedClaim<'_> {
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetFixedClaim::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = seq as i64 - (pos + 1) as i64;
                if diff == 0 {
                    if header
                        .dequeue_pos
                        .value
                        .compare_exchange_weak(pos, pos + 1, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        return TryGetFixedClaim::Loaded(FixedClaimedMessage {
                            _ring: self,
                            ptrs: self.claim_pointers_from_base(base),
                            index,
                            pos,
                            released: false,
                        });
                    }
                } else if diff < 0 {
                    return TryGetFixedClaim::Empty;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
    }

    pub fn try_get_many_fixed_claim(&self, max_messages: usize) -> TryGetManyFixedClaim<'_> {
        if max_messages == 0 {
            return TryGetManyFixedClaim::Loaded(FixedClaimedMessages {
                _ring: self,
                ptrs: self.claim_pointers(),
                pos: 0,
                count: 0,
                released: false,
            });
        }
        self.try_get_many_fixed_claim_nonempty(max_messages)
    }

    pub(crate) fn try_get_many_fixed_claim_nonempty(
        &self,
        max_messages: usize,
    ) -> TryGetManyFixedClaim<'_> {
        debug_assert_ne!(max_messages, 0);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let slots_offset = self.layout.slots_offset;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.base();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_header(header) {
                return TryGetManyFixedClaim::Closed;
            }
            let slots_base = base.add(slots_offset) as *mut SlotMeta;
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                let mut expected_sequence = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - expected_sequence as i64;
                    if diff == 0 {
                        claim_count += 1;
                        expected_sequence += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        std::hint::spin_loop();
                        break;
                    }
                }

                if claim_count == 0 {
                    return TryGetManyFixedClaim::Empty;
                }
                let next_pos = expected_sequence - 1;
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(pos, next_pos, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err()
                {
                    continue;
                }

                return TryGetManyFixedClaim::Loaded(FixedClaimedMessages {
                    _ring: self,
                    ptrs: self.claim_pointers_from_base(base),
                    pos,
                    count: claim_count,
                    released: false,
                });
            }
        }
    }

    #[inline(always)]
    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base(), &self.layout) }
    }

    #[inline(always)]
    fn claim_pointers(&self) -> ClaimPointers {
        self.claim_pointers_from_base(self.base())
    }

    #[inline(always)]
    fn claim_pointers_from_base(&self, base: *mut u8) -> ClaimPointers {
        ClaimPointers {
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
}

impl ClaimedSlot<'_> {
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
            slot.sequence.store(self.pos + 1, Ordering::Release);
        }
        self.published = true;
    }
}

impl Drop for ClaimedSlot<'_> {
    fn drop(&mut self) {
        if !self.published {
            self.publish_inner(0);
        }
    }
}

impl ClaimedMessage<'_> {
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
        }
        self.released = true;
    }
}

impl ClaimedMessages<'_> {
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
            }
        }
        self.released = true;
    }
}

impl Drop for ClaimedMessages<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

impl Drop for ClaimedMessage<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

impl FixedClaimedMessage<'_> {
    pub fn as_slice(&self) -> &[u8] {
        unsafe {
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(self.index * self.ptrs.slot_size);
            std::slice::from_raw_parts(payload, self.ptrs.slot_size)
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
        }
        self.released = true;
    }
}

impl Drop for FixedClaimedMessage<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

impl FixedClaimedMessages<'_> {
    pub fn len(&self) -> usize {
        self.count
    }

    pub fn as_slice(&self, offset: usize) -> &[u8] {
        assert!(
            offset < self.count,
            "claimed fixed message offset out of range"
        );
        let pos = self.pos + offset as u64;
        let index = ring_index(pos, self.ptrs.capacity, self.ptrs.capacity_mask);
        unsafe {
            let payload = self
                .ptrs
                .payload_base_ptr()
                .add(index * self.ptrs.slot_size);
            std::slice::from_raw_parts(payload, self.ptrs.slot_size)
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
            }
        }
        self.released = true;
    }
}

impl Drop for FixedClaimedMessages<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

#[inline(always)]
fn is_closed_header(header: &Header) -> bool {
    header.closed.load(Ordering::Acquire) != 0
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
unsafe fn publish_claimed_sequences(
    slots_base: *mut SlotMeta,
    start_pos: u64,
    capacity_usize: usize,
    capacity: u64,
    capacity_mask: u64,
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
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            let slot = &*slots_base.add(index);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);

            published += 4;
        }

        while published < count {
            let slot = &*slots_base.add(index);
            slot.sequence.store(publish_sequence, Ordering::Release);
            publish_sequence += 1;
            index = advance_ring_index(index, capacity_usize);
            published += 1;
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
unsafe fn copy_fixed_records_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    unsafe {
        copy_full_slot_records_into_slots(base, layout, start_pos, source, count);
    }
}

#[inline(always)]
unsafe fn copy_fixed_records_from_ptr_array(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    sources: *const usize,
    count: usize,
) {
    debug_assert_ne!(count, 0);
    let slot_size = layout.slot_size;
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
                copy_repeated_fixed_records_into_slots(
                    base,
                    layout,
                    start_pos,
                    first_source,
                    prefix_count,
                );
                if prefix_count == count {
                    return;
                }
                index = ring_index(start_pos + prefix_count as u64, capacity, capacity_mask);
                sources_ptr = sources_ptr.add(prefix_count);
                copied = prefix_count;
            } else {
                std::ptr::copy_nonoverlapping(
                    first_source,
                    payload_base.add(index * slot_size),
                    slot_size,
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

            let target0 = payload_base.add(index * slot_size);
            index = advance_ring_index(index, capacity_usize);
            let target1 = payload_base.add(index * slot_size);
            index = advance_ring_index(index, capacity_usize);
            let target2 = payload_base.add(index * slot_size);
            index = advance_ring_index(index, capacity_usize);
            let target3 = payload_base.add(index * slot_size);
            index = advance_ring_index(index, capacity_usize);

            std::ptr::copy_nonoverlapping(source0, target0, slot_size);
            std::ptr::copy_nonoverlapping(source1, target1, slot_size);
            std::ptr::copy_nonoverlapping(source2, target2, slot_size);
            std::ptr::copy_nonoverlapping(source3, target3, slot_size);

            sources_ptr = sources_ptr.add(4);
            copied += 4;
        }
        while copied < count {
            let source = sources_ptr.read() as *const u8;
            sources_ptr = sources_ptr.add(1);
            std::ptr::copy_nonoverlapping(source, payload_base.add(index * slot_size), slot_size);
            index = advance_ring_index(index, capacity_usize);
            copied += 1;
        }
    }
}

#[inline(always)]
unsafe fn copy_repeated_fixed_records_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    unsafe {
        copy_repeated_full_slot_records_into_slots(base, layout, start_pos, source, count);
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

pub fn wait_once(iteration: u32) {
    if iteration < WAIT_SPIN_ITERATIONS {
        std::hint::spin_loop();
    } else if iteration < WAIT_YIELD_ITERATIONS {
        thread::yield_now();
    } else {
        thread::sleep(WAIT_PARK);
    }
}

pub fn deadline(timeout: Option<f64>) -> Option<Instant> {
    timeout.map(|seconds| Instant::now() + Duration::from_secs_f64(seconds.max(0.0)))
}

#[cfg(test)]
mod tests {
    use super::*;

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
    }

    #[test]
    fn packed_copy_into_slots_preserves_power_of_two_wraparound() {
        let layout = Layout::new(4, 2).expect("layout");
        let mut memory = vec![0_u8; layout.total_len];
        let packed = *b"aabbcc";

        unsafe {
            copy_packed_records_into_slots(memory.as_mut_ptr(), &layout, 3, packed.as_ptr(), 2, 3);
        }

        assert_eq!(payload_bytes(&mut memory, &layout, 3), b"aa");
        assert_eq!(payload_bytes(&mut memory, &layout, 0), b"bb");
        assert_eq!(payload_bytes(&mut memory, &layout, 1), b"cc");
    }

    #[test]
    fn packed_copy_from_slots_preserves_non_power_of_two_wraparound() {
        let layout = Layout::new(3, 2).expect("layout");
        let mut memory = vec![0_u8; layout.total_len];
        let packed = *b"aabbcc";
        let mut out = [0_u8; 6];

        unsafe {
            copy_packed_records_into_slots(memory.as_mut_ptr(), &layout, 2, packed.as_ptr(), 2, 3);
            copy_packed_records_from_slots_unchecked(
                memory.as_mut_ptr(),
                &layout,
                2,
                out.as_mut_ptr(),
                2,
                3,
            );
        }

        assert_eq!(&out, b"aabbcc");
    }

    #[test]
    fn full_slot_copy_helpers_preserve_wraparound() {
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
    fn fixed_record_copy_helper_preserves_wraparound() {
        let layout = Layout::new(4, 2).expect("layout");
        let mut memory = vec![0_u8; layout.total_len];
        let packed = *b"aabbccdd";
        let mut out = [0_u8; 8];

        unsafe {
            copy_fixed_records_into_slots(memory.as_mut_ptr(), &layout, 3, packed.as_ptr(), 4);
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
    fn repeated_full_slot_copy_helper_preserves_wraparound() {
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
    fn shared_ring_exposes_full_slot_batch_receive_path() {
        let _method: unsafe fn(&SharedRing, *mut u8, usize) -> TryGetManyFixedInto =
            SharedRing::try_get_many_full_slots_into_ptr;
    }

    #[test]
    fn shared_ring_exposes_full_stride_batch_receive_paths() {
        let _count: unsafe fn(&SharedRing, *mut u8, usize) -> TryGetManyFixedInto =
            SharedRing::try_get_many_full_stride_into_ptr;
        let _lengths: unsafe fn(&SharedRing, *mut u8, *mut usize, usize) -> TryGetManyFixedInto =
            SharedRing::try_get_many_full_stride_into_ptr_with_lengths;
        let _u64_lengths: unsafe fn(&SharedRing, *mut u8, *mut u64, usize) -> TryGetManyFixedInto =
            SharedRing::try_get_many_full_stride_into_ptr_with_u64_lengths;
    }

    #[test]
    fn shared_ring_exposes_u64_length_batch_receive_path() {
        let _method: unsafe fn(&SharedRing, *mut u8, usize, *mut u64, usize) -> TryGetMany =
            SharedRing::try_get_many_into_ptr_with_u64_lengths;
    }

    #[test]
    fn shared_ring_exposes_full_slot_batch_send_path() {
        let _method: unsafe fn(&SharedRing, *const u8, usize) -> TryPutMany =
            SharedRing::try_put_many_full_slots_from_ptr;
        let _array_method: unsafe fn(&SharedRing, *const usize, usize) -> TryPutMany =
            SharedRing::try_put_many_full_slots_from_ptr_array;
    }

    #[test]
    fn shared_ring_exposes_repeated_full_slot_batch_send_path() {
        let _method: unsafe fn(&SharedRing, *const u8, usize) -> TryPutMany =
            SharedRing::try_put_many_repeated_full_slots_from_ptr;
    }

    #[test]
    fn shared_ring_exposes_fixed_pointer_array_batch_send_path() {
        let _method: unsafe fn(&SharedRing, *const usize, usize) -> TryPutMany =
            SharedRing::try_put_many_fixed_from_ptr_array;
    }

    fn payload_bytes<'a>(memory: &'a mut [u8], layout: &Layout, index: usize) -> &'a [u8] {
        unsafe {
            let ptr = payload_ptr(memory.as_mut_ptr(), layout, index);
            std::slice::from_raw_parts(ptr, layout.slot_size)
        }
    }

    #[test]
    fn wait_strategy_uses_low_latency_park_bucket() {
        assert!(WAIT_PARK <= Duration::from_micros(5));
    }

    #[test]
    fn claimed_get_holds_slot_until_dropped() {
        let ring = SharedRing::create(2, 16).expect("ring");
        assert!(matches!(ring.try_put(b"abc"), TryPut::Stored));

        let claim = match ring.try_get_claim() {
            TryGetClaim::Loaded(claim) => claim,
            TryGetClaim::Empty => panic!("expected claimed message"),
            TryGetClaim::Closed => panic!("queue should be open"),
        };
        assert_eq!(claim.as_slice(), b"abc");

        assert!(matches!(ring.try_put(b"def"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"ghi"), TryPut::Full));

        drop(claim);
        assert!(matches!(ring.try_put(b"ghi"), TryPut::Stored));
    }

    #[test]
    fn claimed_put_publishes_written_payload_on_publish() {
        let ring = SharedRing::create(2, 16).expect("ring");
        let mut claim = match ring.try_claim_put() {
            TryPutClaim::Claimed(claim) => claim,
            TryPutClaim::Full => panic!("expected claimed slot"),
            TryPutClaim::Closed => panic!("queue should be open"),
        };
        claim.as_mut_slice()[..3].copy_from_slice(b"abc");
        claim.publish(3);

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"abc"),
            TryGet::Empty => panic!("expected message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn shared_ring_exposes_single_message_raw_pointer_send_path() {
        let _method: unsafe fn(&SharedRing, *const u8, usize) -> TryPut =
            SharedRing::try_put_from_ptr;
    }

    #[test]
    fn bulk_put_from_ptr_preserves_fifo_order() {
        let ring = SharedRing::create(4, 4).expect("ring");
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
    fn bulk_get_into_ptr_drains_ready_messages_and_keeps_remaining_fifo() {
        let ring = SharedRing::create(4, 4).expect("ring");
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
    fn bulk_get_into_ptr_with_lengths_batches_payloads_and_lengths() {
        let ring = SharedRing::create(4, 4).expect("ring");
        assert!(matches!(ring.try_put(b"a"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"bb"), TryPut::Stored));
        assert!(matches!(ring.try_put(b"ccc"), TryPut::Stored));
        let mut buffer = [0_u8; 8];
        let mut lengths = [0_usize; 2];

        let loaded = unsafe {
            ring.try_get_many_into_ptr_with_lengths(buffer.as_mut_ptr(), 4, lengths.as_mut_ptr(), 2)
        };
        assert!(matches!(loaded, TryGetMany::Loaded(2)));
        assert_eq!(&lengths, &[1, 2]);
        assert_eq!(&buffer[..4], b"a\0\0\0");
        assert_eq!(&buffer[4..], b"bb\0\0");

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"ccc"),
            TryGet::Empty => panic!("expected remaining message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn bulk_fixed_get_into_ptr_unchecked_copies_fixed_records() {
        let ring = SharedRing::create(4, 4).expect("ring");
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
    fn fixed_claimed_get_many_returns_full_slot_records_and_releases_on_drop() {
        let ring = SharedRing::create(3, 2).expect("ring");
        let packed = *b"aabbcc";
        assert!(matches!(
            unsafe { ring.try_put_many_fixed_from_ptr(packed.as_ptr(), 3) },
            TryPutMany::Stored(3)
        ));

        let claim = match ring.try_get_many_fixed_claim(2) {
            TryGetManyFixedClaim::Loaded(claim) => claim,
            TryGetManyFixedClaim::Empty => panic!("expected fixed records"),
            TryGetManyFixedClaim::Closed => panic!("queue should be open"),
        };
        assert_eq!(claim.len(), 2);
        assert_eq!(claim.as_slice(0), b"aa");
        assert_eq!(claim.as_slice(1), b"bb");
        assert!(matches!(ring.try_put(b"dd"), TryPut::Full));

        drop(claim);
        assert!(matches!(ring.try_put(b"dd"), TryPut::Stored));
    }

    #[test]
    fn bulk_fixed_repeated_put_publishes_identical_records() {
        let ring = SharedRing::create(4, 2).expect("ring");
        let record = *b"xy";

        assert!(matches!(
            unsafe { ring.try_put_many_fixed_repeated_from_ptr(record.as_ptr(), 3) },
            TryPutMany::Stored(3)
        ));

        let mut buffer = [0_u8; 6];
        let loaded =
            unsafe { ring.try_get_many_fixed_into_ptr_unchecked(buffer.as_mut_ptr(), 2, 3) };
        assert!(matches!(loaded, TryGetManyFixedInto::Loaded(3)));
        assert_eq!(&buffer, b"xyxyxy");
    }

    #[test]
    fn bulk_repeated_put_publishes_variable_length_payloads_with_wraparound() {
        let ring = SharedRing::create(3, 4).expect("ring");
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
    fn fixed_claimed_get_returns_full_slot_record_and_releases_on_drop() {
        let ring = SharedRing::create(2, 2).expect("ring");
        let payload = *b"aa";
        let second = *b"bb";
        let third = *b"cc";
        assert!(matches!(
            unsafe { ring.try_put_fixed_from_ptr(payload.as_ptr()) },
            TryPut::Stored
        ));

        let claim = match ring.try_get_fixed_claim() {
            TryGetFixedClaim::Loaded(claim) => claim,
            TryGetFixedClaim::Empty => panic!("expected fixed record"),
            TryGetFixedClaim::Closed => panic!("queue should be open"),
        };
        assert_eq!(claim.as_slice(), b"aa");
        assert!(matches!(
            unsafe { ring.try_put_fixed_from_ptr(second.as_ptr()) },
            TryPut::Stored
        ));
        assert!(matches!(
            unsafe { ring.try_put_fixed_from_ptr(third.as_ptr()) },
            TryPut::Full
        ));

        drop(claim);
        assert!(matches!(
            unsafe { ring.try_put_fixed_from_ptr(third.as_ptr()) },
            TryPut::Stored
        ));
    }

    #[test]
    fn bulk_put_from_payloads_preserves_variable_lengths() {
        let ring = SharedRing::create(4, 4).expect("ring");
        let first = *b"a";
        let second = *b"bb";
        let third = *b"ccc";
        let payloads = [
            SharedBatchPayload {
                ptr: first.as_ptr() as usize,
                len: 1,
            },
            SharedBatchPayload {
                ptr: second.as_ptr() as usize,
                len: 2,
            },
            SharedBatchPayload {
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
    fn claimed_get_many_holds_slots_until_dropped() {
        let ring = SharedRing::create(3, 4).expect("ring");
        let payloads = *b"aabbcc";
        assert!(matches!(
            unsafe { ring.try_put_many_from_ptr(payloads.as_ptr(), 2, 3) },
            TryPutMany::Stored(3)
        ));

        let claim = match ring.try_get_many_claim(2) {
            TryGetManyClaim::Loaded(claim) => claim,
            TryGetManyClaim::Empty => panic!("expected messages"),
            TryGetManyClaim::Closed => panic!("queue should be open"),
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
