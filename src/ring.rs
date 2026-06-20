use crate::layout::{header_ptr, payload_ptr, slot_meta_ptr, validate_header, Header, Layout};
use crate::shared_memory::SharedMemory;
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

pub struct ClaimedMessage<'a> {
    ring: &'a SharedRing,
    index: usize,
    pos: u64,
    len: usize,
    released: bool,
}

pub struct FixedClaimedMessage<'a> {
    ring: &'a SharedRing,
    index: usize,
    pos: u64,
    released: bool,
}

pub struct ClaimedSlot<'a> {
    ring: &'a SharedRing,
    index: usize,
    pos: u64,
    published: bool,
}

pub struct ClaimedMessages<'a> {
    ring: &'a SharedRing,
    pos: u64,
    count: usize,
    released: bool,
}

pub struct FixedClaimedMessages<'a> {
    ring: &'a SharedRing,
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

    pub fn capacity(&self) -> usize {
        self.layout.capacity
    }

    pub fn slot_size(&self) -> usize {
        self.layout.slot_size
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

    pub unsafe fn try_put_many_from_ptr(
        &self,
        source: *const u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryPutMany {
        assert!(
            payload_size <= self.layout.slot_size,
            "payload exceeds slot_size"
        );
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                copy_packed_records_into_slots(
                    self.base(),
                    &self.layout,
                    pos,
                    source,
                    payload_size,
                    claim_count,
                );
                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    slot.len.store(payload_size as u32, Ordering::Relaxed);
                    slot.sequence.store(current + 1, Ordering::Release);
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
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let payload = payloads.add(offset).read();
                    assert!(
                        payload.len <= self.layout.slot_size,
                        "payload exceeds slot_size"
                    );
                    if payload.len > 0 {
                        let target = payload_ptr(self.base(), &self.layout, index);
                        std::ptr::copy_nonoverlapping(
                            payload.ptr as *const u8,
                            target,
                            payload.len,
                        );
                    }
                    slot.len.store(payload.len as u32, Ordering::Relaxed);
                    slot.sequence.store(current + 1, Ordering::Release);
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
        assert!(
            payload_size <= self.layout.slot_size,
            "payload exceeds slot_size"
        );
        if max_messages == 0 {
            return TryPutMany::Stored(0);
        }
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                copy_repeated_payload_into_slots(
                    self.base(),
                    &self.layout,
                    pos,
                    source,
                    payload_size,
                    claim_count,
                );
                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    slot.len.store(payload_size as u32, Ordering::Relaxed);
                    slot.sequence.store(current + 1, Ordering::Release);
                }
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
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                copy_packed_records_into_slots(
                    self.base(),
                    &self.layout,
                    pos,
                    source,
                    self.layout.slot_size,
                    claim_count,
                );
                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    slot.sequence.store(current + 1, Ordering::Release);
                }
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
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                copy_repeated_fixed_records_into_slots(
                    self.base(),
                    &self.layout,
                    pos,
                    source,
                    claim_count,
                );
                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    slot.sequence.store(current + 1, Ordering::Release);
                }
                return TryPutMany::Stored(claim_count);
            }
        }
    }

    pub unsafe fn try_put_fixed_from_ptr(&self, source: *const u8) -> TryPut {
        if self.is_closed() {
            return TryPut::Closed;
        }
        let capacity = self.layout.capacity as u64;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPut::Full;
                    }
                }
                let index = (pos % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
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
                        payload_ptr(self.base(), &self.layout, index),
                        self.layout.slot_size,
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
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutMany::Full;
                    }
                }

                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - current as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .enqueue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                copy_fixed_records_from_ptr_array(
                    self.base(),
                    &self.layout,
                    pos,
                    sources,
                    claim_count,
                );
                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    slot.sequence.store(current + 1, Ordering::Release);
                }
                return TryPutMany::Stored(claim_count);
            }
        }
    }

    pub fn try_claim_put(&self) -> TryPutClaim<'_> {
        if self.is_closed() {
            return TryPutClaim::Closed;
        }
        let capacity = self.layout.capacity as u64;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                if capacity == 1 {
                    let deq = header.dequeue_pos.value.load(Ordering::Acquire);
                    if pos.saturating_sub(deq) >= capacity {
                        return TryPutClaim::Full;
                    }
                }
                let index = (pos % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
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
                            ring: self,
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
        if self.is_closed() {
            return TryGet::Closed;
        }
        let capacity = self.layout.capacity as u64;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = (pos % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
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
                        let payload = payload_ptr(self.base(), &self.layout, index);
                        let mut out = vec![0_u8; len];
                        std::ptr::copy_nonoverlapping(payload, out.as_mut_ptr(), len);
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
        if self.is_closed() {
            return TryGetMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        let check_payload_size = target_stride < self.layout.slot_size;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - (current + 1) as i64;
                    if diff == 0 {
                        if check_payload_size
                            && slot.len.load(Ordering::Relaxed) as usize > target_stride
                        {
                            if claim_count == 0 {
                                return TryGetMany::PayloadTooLarge(
                                    slot.len.load(Ordering::Relaxed) as usize,
                                );
                            }
                            break;
                        }
                        claim_count += 1;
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
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
                    if len > 0 {
                        let payload = payload_ptr(self.base(), &self.layout, index);
                        std::ptr::copy_nonoverlapping(
                            payload,
                            target.add(offset * target_stride),
                            len,
                        );
                    }
                    slot.sequence.store(current + capacity, Ordering::Release);
                }
                return TryGetMany::Loaded(claim_count);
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
        if self.is_closed() {
            return TryGetMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        let check_payload_size = target_stride < self.layout.slot_size;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - (current + 1) as i64;
                    if diff == 0 {
                        if check_payload_size
                            && slot.len.load(Ordering::Relaxed) as usize > target_stride
                        {
                            if claim_count == 0 {
                                return TryGetMany::PayloadTooLarge(
                                    slot.len.load(Ordering::Relaxed) as usize,
                                );
                            }
                            break;
                        }
                        claim_count += 1;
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
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
                    lengths.add(offset).write(len);
                    if len > 0 {
                        let payload = payload_ptr(self.base(), &self.layout, index);
                        std::ptr::copy_nonoverlapping(
                            payload,
                            target.add(offset * target_stride),
                            len,
                        );
                    }
                    slot.sequence.store(current + capacity, Ordering::Release);
                }
                return TryGetMany::Loaded(claim_count);
            }
        }
    }

    pub unsafe fn try_get_many_fixed_into_ptr_unchecked(
        &self,
        target: *mut u8,
        payload_size: usize,
        max_messages: usize,
    ) -> TryGetMany {
        assert!(
            payload_size <= self.layout.slot_size,
            "payload exceeds slot_size"
        );
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        if self.is_closed() {
            return TryGetMany::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - (current + 1) as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                copy_packed_records_from_slots_unchecked(
                    self.base(),
                    &self.layout,
                    pos,
                    target,
                    payload_size,
                    claim_count,
                );
                for offset in 0..claim_count {
                    let current = pos + offset as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    slot.sequence.store(current + capacity, Ordering::Release);
                }
                return TryGetMany::Loaded(claim_count);
            }
        }
    }

    pub fn try_get_claim(&self) -> TryGetClaim<'_> {
        if self.is_closed() {
            return TryGetClaim::Closed;
        }
        let capacity = self.layout.capacity as u64;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = (pos % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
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
                            ring: self,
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
                ring: self,
                pos: 0,
                count: 0,
                released: false,
            });
        }
        if self.is_closed() {
            return TryGetManyClaim::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - (current + 1) as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                return TryGetManyClaim::Loaded(ClaimedMessages {
                    ring: self,
                    pos,
                    count: claim_count,
                    released: false,
                });
            }
        }
    }

    pub fn try_get_fixed_claim(&self) -> TryGetFixedClaim<'_> {
        if self.is_closed() {
            return TryGetFixedClaim::Closed;
        }
        let capacity = self.layout.capacity as u64;
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let index = (pos % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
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
                            ring: self,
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
                ring: self,
                pos: 0,
                count: 0,
                released: false,
            });
        }
        if self.is_closed() {
            return TryGetManyFixedClaim::Closed;
        }
        let capacity = self.layout.capacity as u64;
        let max_claim = max_messages.min(self.layout.capacity);
        unsafe {
            let header = &*self.header();
            loop {
                let pos = header.dequeue_pos.value.load(Ordering::Relaxed);
                let mut claim_count = 0;
                while claim_count < max_claim {
                    let current = pos + claim_count as u64;
                    let index = (current % capacity) as usize;
                    let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = seq as i64 - (current + 1) as i64;
                    if diff == 0 {
                        claim_count += 1;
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
                if header
                    .dequeue_pos
                    .value
                    .compare_exchange_weak(
                        pos,
                        pos + claim_count as u64,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_err()
                {
                    continue;
                }

                return TryGetManyFixedClaim::Loaded(FixedClaimedMessages {
                    ring: self,
                    pos,
                    count: claim_count,
                    released: false,
                });
            }
        }
    }

    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base(), &self.layout) }
    }

    fn base(&self) -> *mut u8 {
        unsafe { self.memory.as_mut_slice().as_mut_ptr() }
    }
}

impl ClaimedSlot<'_> {
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe {
            let payload = payload_ptr(self.ring.base(), &self.ring.layout, self.index);
            std::slice::from_raw_parts_mut(payload, self.ring.layout.slot_size)
        }
    }

    pub fn publish(mut self, len: usize) {
        self.publish_inner(len);
    }

    fn publish_inner(&mut self, len: usize) {
        if self.published {
            return;
        }
        assert!(
            len <= self.ring.layout.slot_size,
            "payload exceeds slot_size"
        );
        unsafe {
            let slot = &*slot_meta_ptr(self.ring.base(), &self.ring.layout, self.index);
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
            let payload = payload_ptr(self.ring.base(), &self.ring.layout, self.index);
            std::slice::from_raw_parts(payload, self.len)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        unsafe {
            let slot = &*slot_meta_ptr(self.ring.base(), &self.ring.layout, self.index);
            slot.sequence.store(
                self.pos + self.ring.layout.capacity as u64,
                Ordering::Release,
            );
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
        let index = (pos % self.ring.layout.capacity as u64) as usize;
        unsafe {
            let slot = &*slot_meta_ptr(self.ring.base(), &self.ring.layout, index);
            let len = slot.len.load(Ordering::Relaxed) as usize;
            let payload = payload_ptr(self.ring.base(), &self.ring.layout, index);
            std::slice::from_raw_parts(payload, len)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        unsafe {
            for offset in 0..self.count {
                let current = self.pos + offset as u64;
                let index = (current % self.ring.layout.capacity as u64) as usize;
                let slot = &*slot_meta_ptr(self.ring.base(), &self.ring.layout, index);
                slot.sequence.store(
                    current + self.ring.layout.capacity as u64,
                    Ordering::Release,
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
            let payload = payload_ptr(self.ring.base(), &self.ring.layout, self.index);
            std::slice::from_raw_parts(payload, self.ring.layout.slot_size)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        unsafe {
            let slot = &*slot_meta_ptr(self.ring.base(), &self.ring.layout, self.index);
            slot.sequence.store(
                self.pos + self.ring.layout.capacity as u64,
                Ordering::Release,
            );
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
        let index = (pos % self.ring.layout.capacity as u64) as usize;
        unsafe {
            let payload = payload_ptr(self.ring.base(), &self.ring.layout, index);
            std::slice::from_raw_parts(payload, self.ring.layout.slot_size)
        }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        unsafe {
            for offset in 0..self.count {
                let current = self.pos + offset as u64;
                let index = (current % self.ring.layout.capacity as u64) as usize;
                let slot = &*slot_meta_ptr(self.ring.base(), &self.ring.layout, index);
                slot.sequence.store(
                    current + self.ring.layout.capacity as u64,
                    Ordering::Release,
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

unsafe fn copy_packed_records_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    payload_size: usize,
    count: usize,
) {
    if payload_size == 0 || count == 0 {
        return;
    }
    unsafe {
        if payload_size == layout.slot_size {
            let start_index = (start_pos % layout.capacity as u64) as usize;
            let first_count = count.min(layout.capacity - start_index);
            let first_bytes = first_count * payload_size;
            std::ptr::copy_nonoverlapping(
                source,
                payload_ptr(base, layout, start_index),
                first_bytes,
            );
            let second_count = count - first_count;
            if second_count > 0 {
                std::ptr::copy_nonoverlapping(
                    source.add(first_bytes),
                    payload_ptr(base, layout, 0),
                    second_count * payload_size,
                );
            }
            return;
        }
        for offset in 0..count {
            let index = ((start_pos + offset as u64) % layout.capacity as u64) as usize;
            std::ptr::copy_nonoverlapping(
                source.add(offset * payload_size),
                payload_ptr(base, layout, index),
                payload_size,
            );
        }
    }
}

unsafe fn copy_packed_records_from_slots_unchecked(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    target: *mut u8,
    payload_size: usize,
    count: usize,
) {
    if payload_size == 0 || count == 0 {
        return;
    }
    unsafe {
        if payload_size == layout.slot_size {
            let start_index = (start_pos % layout.capacity as u64) as usize;
            let first_count = count.min(layout.capacity - start_index);
            let first_bytes = first_count * payload_size;
            std::ptr::copy_nonoverlapping(
                payload_ptr(base, layout, start_index),
                target,
                first_bytes,
            );
            let second_count = count - first_count;
            if second_count > 0 {
                std::ptr::copy_nonoverlapping(
                    payload_ptr(base, layout, 0),
                    target.add(first_bytes),
                    second_count * payload_size,
                );
            }
            return;
        }
        for offset in 0..count {
            let index = ((start_pos + offset as u64) % layout.capacity as u64) as usize;
            std::ptr::copy_nonoverlapping(
                payload_ptr(base, layout, index),
                target.add(offset * payload_size),
                payload_size,
            );
        }
    }
}

unsafe fn copy_fixed_records_from_ptr_array(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    sources: *const usize,
    count: usize,
) {
    if count == 0 {
        return;
    }
    unsafe {
        for offset in 0..count {
            let index = ((start_pos + offset as u64) % layout.capacity as u64) as usize;
            let source = sources.add(offset).read() as *const u8;
            std::ptr::copy_nonoverlapping(
                source,
                payload_ptr(base, layout, index),
                layout.slot_size,
            );
        }
    }
}

unsafe fn copy_repeated_fixed_records_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    count: usize,
) {
    unsafe {
        copy_repeated_payload_into_slots(base, layout, start_pos, source, layout.slot_size, count);
    }
}

unsafe fn copy_repeated_payload_into_slots(
    base: *mut u8,
    layout: &Layout,
    start_pos: u64,
    source: *const u8,
    payload_size: usize,
    count: usize,
) {
    if count == 0 {
        return;
    }
    unsafe {
        if payload_size == layout.slot_size {
            let start_index = (start_pos % layout.capacity as u64) as usize;
            let first_count = count.min(layout.capacity - start_index);
            fill_repeated_records(
                payload_ptr(base, layout, start_index),
                source,
                layout.slot_size,
                first_count,
            );
            let second_count = count - first_count;
            if second_count > 0 {
                fill_repeated_records(
                    payload_ptr(base, layout, 0),
                    source,
                    layout.slot_size,
                    second_count,
                );
            }
            return;
        }
        if payload_size == 0 {
            return;
        }
        let start_index = (start_pos % layout.capacity as u64) as usize;
        for offset in 0..count {
            let index = (start_index + offset) % layout.capacity;
            std::ptr::copy_nonoverlapping(source, payload_ptr(base, layout, index), payload_size);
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
        assert!(matches!(loaded, TryGetMany::Loaded(2)));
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
        assert!(matches!(loaded, TryGetMany::Loaded(3)));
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
