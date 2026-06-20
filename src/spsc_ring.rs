use crate::layout::{header_ptr, payload_ptr, slot_meta_ptr, validate_header, Header, Layout};
#[cfg(test)]
use crate::ring::TryGet;
use crate::ring::{TryGetMany, TryPut, TryPutMany};
use crate::shared_memory::SharedMemory;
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

pub struct SpscClaimedSlot<'a> {
    ring: &'a SpscRing,
    index: usize,
    pos: u64,
    published: bool,
}

pub struct SpscClaimedMessage<'a> {
    ring: &'a SpscRing,
    index: usize,
    pos: u64,
    len: usize,
    released: bool,
}

pub struct SpscClaimedMessages<'a> {
    ring: &'a SpscRing,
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
            SpscTryPutClaim::Claimed(claim) => claim,
            SpscTryPutClaim::Full => return TryPut::Full,
            SpscTryPutClaim::Closed => return TryPut::Closed,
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
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let available = self.available_for_put(enqueue_pos, max_messages);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity = self.layout.capacity as u64;
            let claim_count = max_messages.min(available).min(self.layout.capacity);
            for offset in 0..claim_count {
                let current = enqueue_pos + offset as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                if payload_size > 0 {
                    let payload = payload_ptr(self.base(), &self.layout, index);
                    std::ptr::copy_nonoverlapping(
                        source.add(offset * payload_size),
                        payload,
                        payload_size,
                    );
                }
                slot.len.store(payload_size as u32, Ordering::Relaxed);
                slot.sequence.store(current + 1, Ordering::Release);
            }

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
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let available = self.available_for_put(enqueue_pos, max_messages);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity = self.layout.capacity as u64;
            let claim_count = max_messages.min(available).min(self.layout.capacity);
            copy_repeated_payload_into_slots(
                self.base(),
                &self.layout,
                enqueue_pos,
                source,
                payload_size,
                claim_count,
            );
            for offset in 0..claim_count {
                let current = enqueue_pos + offset as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                slot.len.store(payload_size as u32, Ordering::Relaxed);
                slot.sequence.store(current + 1, Ordering::Release);
            }

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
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
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let available = self.available_for_put(enqueue_pos, max_messages);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity = self.layout.capacity as u64;
            let claim_count = max_messages.min(available).min(self.layout.capacity);
            copy_packed_records_into_slots(
                self.base(),
                &self.layout,
                enqueue_pos,
                source,
                self.layout.slot_size,
                claim_count,
            );
            for offset in 0..claim_count {
                let current = enqueue_pos + offset as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                slot.len
                    .store(self.layout.slot_size as u32, Ordering::Relaxed);
                slot.sequence.store(current + 1, Ordering::Release);
            }

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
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
        if self.is_closed() {
            return TryPutMany::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            let available = self.available_for_put(enqueue_pos, max_messages);
            if available == 0 {
                return TryPutMany::Full;
            }
            let capacity = self.layout.capacity as u64;
            let claim_count = max_messages.min(available).min(self.layout.capacity);
            for offset in 0..claim_count {
                let current = enqueue_pos + offset as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                let payload = payloads.add(offset).read();
                assert!(
                    payload.len <= self.layout.slot_size,
                    "payload exceeds slot_size"
                );
                if payload.len > 0 {
                    std::ptr::copy_nonoverlapping(
                        payload.ptr as *const u8,
                        payload_ptr(self.base(), &self.layout, index),
                        payload.len,
                    );
                }
                slot.len.store(payload.len as u32, Ordering::Relaxed);
                slot.sequence.store(current + 1, Ordering::Release);
            }

            let next_pos = enqueue_pos + claim_count as u64;
            self.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .enqueue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryPutMany::Stored(claim_count)
        }
    }

    pub fn try_claim_put(&self) -> SpscTryPutClaim<'_> {
        if self.is_closed() {
            return SpscTryPutClaim::Closed;
        }
        unsafe {
            let enqueue_pos = self.enqueue_pos.load(Ordering::Relaxed);
            if self.layout.capacity == 1 {
                let dequeue_pos = (*self.header()).dequeue_pos.value.load(Ordering::Acquire);
                if enqueue_pos.saturating_sub(dequeue_pos) >= 1 {
                    return SpscTryPutClaim::Full;
                }
            }
            let index = (enqueue_pos % self.layout.capacity as u64) as usize;
            let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as i64 - enqueue_pos as i64;
            if diff == 0 {
                SpscTryPutClaim::Claimed(SpscClaimedSlot {
                    ring: self,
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
        if self.is_closed() {
            return SpscTryGetClaim::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let index = (dequeue_pos % self.layout.capacity as u64) as usize;
            let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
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
                index,
                pos: dequeue_pos,
                len,
                released: false,
            })
        }
    }

    pub fn try_get_many_claim(&self, max_messages: usize) -> SpscTryGetManyClaim<'_> {
        if max_messages == 0 {
            return SpscTryGetManyClaim::Loaded(SpscClaimedMessages {
                ring: self,
                pos: self.dequeue_pos.load(Ordering::Relaxed),
                count: 0,
                released: false,
            });
        }
        if self.is_closed() {
            return SpscTryGetManyClaim::Closed;
        }
        let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
        let available = self.available_for_get(dequeue_pos, max_messages);
        if available == 0 {
            return SpscTryGetManyClaim::Empty;
        }
        let claim_count = max_messages.min(available).min(self.layout.capacity);
        SpscTryGetManyClaim::Loaded(SpscClaimedMessages {
            ring: self,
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
        if self.is_closed() {
            return TryGetMany::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let available = self.available_for_get(dequeue_pos, max_messages);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let capacity = self.layout.capacity as u64;
            let max_claim = max_messages.min(available).min(self.layout.capacity);
            let check_payload_size = target_stride < self.layout.slot_size;
            let mut claim_count = 0;
            while claim_count < max_claim {
                let current = dequeue_pos + claim_count as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                if check_payload_size && slot.len.load(Ordering::Relaxed) as usize > target_stride {
                    if claim_count == 0 {
                        return TryGetMany::PayloadTooLarge(
                            slot.len.load(Ordering::Relaxed) as usize
                        );
                    }
                    break;
                }
                claim_count += 1;
            }

            if claim_count == 0 {
                return TryGetMany::Empty;
            }
            for offset in 0..claim_count {
                let current = dequeue_pos + offset as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                if len > 0 {
                    let payload = payload_ptr(self.base(), &self.layout, index);
                    std::ptr::copy_nonoverlapping(payload, target.add(offset * target_stride), len);
                }
                slot.sequence.store(current + capacity, Ordering::Release);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetMany::Loaded(claim_count)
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
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let available = self.available_for_get(dequeue_pos, max_messages);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let capacity = self.layout.capacity as u64;
            let max_claim = max_messages.min(available).min(self.layout.capacity);
            let check_payload_size = target_stride < self.layout.slot_size;
            let mut claim_count = 0;
            while claim_count < max_claim {
                let current = dequeue_pos + claim_count as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                if check_payload_size && slot.len.load(Ordering::Relaxed) as usize > target_stride {
                    if claim_count == 0 {
                        return TryGetMany::PayloadTooLarge(
                            slot.len.load(Ordering::Relaxed) as usize
                        );
                    }
                    break;
                }
                claim_count += 1;
            }

            if claim_count == 0 {
                return TryGetMany::Empty;
            }
            for offset in 0..claim_count {
                let current = dequeue_pos + offset as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                let len = slot.len.load(Ordering::Relaxed) as usize;
                lengths.add(offset).write(len);
                if len > 0 {
                    let payload = payload_ptr(self.base(), &self.layout, index);
                    std::ptr::copy_nonoverlapping(payload, target.add(offset * target_stride), len);
                }
                slot.sequence.store(current + capacity, Ordering::Release);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetMany::Loaded(claim_count)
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
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let available = self.available_for_get(dequeue_pos, max_messages);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let capacity = self.layout.capacity as u64;
            let claim_count = max_messages.min(available).min(self.layout.capacity);
            for offset in 0..claim_count {
                let current = dequeue_pos + offset as u64;
                let index = (current % capacity) as usize;
                if payload_size > 0 {
                    let payload = payload_ptr(self.base(), &self.layout, index);
                    std::ptr::copy_nonoverlapping(
                        payload,
                        target.add(offset * payload_size),
                        payload_size,
                    );
                }
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                slot.sequence.store(current + capacity, Ordering::Release);
            }

            let next_pos = dequeue_pos + claim_count as u64;
            self.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*self.header())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
            TryGetMany::Loaded(claim_count)
        }
    }

    pub unsafe fn try_get_many_full_slots_into_ptr(
        &self,
        target: *mut u8,
        max_messages: usize,
    ) -> TryGetMany {
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        if self.is_closed() {
            return TryGetMany::Closed;
        }
        unsafe {
            let dequeue_pos = self.dequeue_pos.load(Ordering::Relaxed);
            let available = self.available_for_get(dequeue_pos, max_messages);
            if available == 0 {
                return TryGetMany::Empty;
            }
            let capacity = self.layout.capacity as u64;
            let claim_count = max_messages.min(available).min(self.layout.capacity);
            copy_packed_records_from_slots_unchecked(
                self.base(),
                &self.layout,
                dequeue_pos,
                target,
                self.layout.slot_size,
                claim_count,
            );
            for offset in 0..claim_count {
                let current = dequeue_pos + offset as u64;
                let index = (current % capacity) as usize;
                let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
                slot.sequence.store(current + capacity, Ordering::Release);
            }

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
        unsafe { header_ptr(self.base(), &self.layout) }
    }

    fn base(&self) -> *mut u8 {
        unsafe { self.memory.as_mut_slice().as_mut_ptr() }
    }

    fn available_for_put(&self, enqueue_pos: u64, requested: usize) -> usize {
        let capacity = self.layout.capacity as u64;
        let cached_dequeue_pos = self.cached_dequeue_pos.load(Ordering::Relaxed);
        let mut used = enqueue_pos.saturating_sub(cached_dequeue_pos);
        let desired = requested.min(self.layout.capacity) as u64;
        if used >= capacity || capacity.saturating_sub(used) < desired {
            let refreshed_dequeue_pos = self.refresh_cached_dequeue_pos();
            used = enqueue_pos.saturating_sub(refreshed_dequeue_pos);
            if used >= capacity {
                return 0;
            }
        }
        (capacity - used) as usize
    }

    fn available_for_get(&self, dequeue_pos: u64, requested: usize) -> usize {
        let capacity = self.layout.capacity as u64;
        let cached_enqueue_pos = self.cached_enqueue_pos.load(Ordering::Relaxed);
        let mut available = cached_enqueue_pos.saturating_sub(dequeue_pos);
        let desired = requested.min(self.layout.capacity) as u64;
        if available < desired {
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

impl SpscClaimedSlot<'_> {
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
            let next_pos = self.pos + 1;
            slot.sequence.store(next_pos, Ordering::Release);
            self.ring.enqueue_pos.store(next_pos, Ordering::Relaxed);
            (*self.ring.header())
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
            let next_pos = self.pos + 1;
            self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*self.ring.header())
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
            let next_pos = self.pos + self.count as u64;
            self.ring.dequeue_pos.store(next_pos, Ordering::Relaxed);
            (*self.ring.header())
                .dequeue_pos
                .value
                .store(next_pos, Ordering::Release);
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

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(matches!(loaded, TryGetMany::Loaded(2)));
        assert_eq!(&buffer, b"aabb");

        match ring.try_get() {
            TryGet::Loaded(data) => assert_eq!(data, b"cc"),
            TryGet::Empty => panic!("expected remaining message"),
            TryGet::Closed => panic!("queue should be open"),
        }
    }

    #[test]
    fn spsc_packed_copy_helpers_handle_wraparound() {
        let ring = SpscRing::create(3, 2).expect("ring");
        let packed = *b"aabbcc";
        let mut out = [0_u8; 6];

        unsafe {
            copy_packed_records_into_slots(ring.base(), &ring.layout, 2, packed.as_ptr(), 2, 3);
            copy_packed_records_from_slots_unchecked(
                ring.base(),
                &ring.layout,
                2,
                out.as_mut_ptr(),
                2,
                3,
            );
        }

        assert_eq!(&out, b"aabbcc");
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
            TryGetMany::Loaded(2)
        ));
        assert_eq!(&first, b"aabb");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut second = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_full_slots_into_ptr(second.as_mut_ptr(), 2) },
            TryGetMany::Loaded(2)
        ));
        assert_eq!(&second, b"ccdd");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut empty = [0_u8; 2];
        assert!(matches!(
            unsafe { ring.try_get_many_full_slots_into_ptr(empty.as_mut_ptr(), 1) },
            TryGetMany::Empty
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
            TryGetMany::Loaded(2)
        ));
        assert_eq!(&first, b"aabb");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut second = [0_u8; 4];
        assert!(matches!(
            unsafe { ring.try_get_many_fixed_into_ptr_unchecked(second.as_mut_ptr(), 2, 2) },
            TryGetMany::Loaded(2)
        ));
        assert_eq!(&second, b"ccdd");
        assert_eq!(ring.test_enqueue_refresh_count(), 1);

        let mut empty = [0_u8; 2];
        assert!(matches!(
            unsafe { ring.try_get_many_fixed_into_ptr_unchecked(empty.as_mut_ptr(), 2, 1) },
            TryGetMany::Empty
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
