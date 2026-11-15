use crate::layout::{
    advance_ring_index, fill_fixed_u64_lengths, header_ptr, initialize_region, is_closed_acquire,
    is_closed_fast, ring_index, validate_header, Header, Layout, SlotMeta,
};
use crate::shared_memory::SharedMemory;
use crate::sync::{spin_loop, Ordering};
use crate::wait::{close_header, notify_consumers, notify_producers};

pub struct SharedRing {
    memory: SharedMemory,
    layout: Layout,
}

#[derive(Debug, Eq, PartialEq)]
pub enum TryPut {
    Stored,
    Full,
    Closed,
}

#[derive(Debug, Eq, PartialEq)]
pub enum TryPutMany {
    Stored(usize),
    Full,
    Closed,
}

#[derive(Debug, Eq, PartialEq)]
pub enum TryGetInto {
    Loaded(usize),
    PayloadTooLarge(usize),
    Empty,
    Closed,
}

#[derive(Debug, Eq, PartialEq)]
pub enum TryGetFixedInto {
    Loaded(usize),
    Empty,
    Closed,
}

#[derive(Debug, Eq, PartialEq)]
pub enum TryGetMany {
    Loaded(usize),
    Empty,
    Closed,
    PayloadTooLarge(usize),
}

#[derive(Debug, Eq, PartialEq)]
pub enum TryGetManyFixedInto {
    Loaded(usize),
    Empty,
    Closed,
}

pub enum TryGetClaim<'a> {
    Loaded(ClaimedMessage<'a>),
    Empty,
    Closed,
}

pub enum TryGetManyClaim<'a> {
    Loaded(ClaimedMessages<'a>),
    Empty,
    Closed,
}

#[derive(Clone, Copy)]
pub(crate) struct RawMpmcReadClaim {
    pub slot_addr: usize,
    pub index: usize,
    pub pos: u64,
    pub ptr_addr: usize,
    pub len: usize,
}

#[derive(Clone, Copy)]
struct ClaimPointers {
    header: usize,
    slots_base: usize,
    payload_base: usize,
    slot_size: usize,
    capacity: u64,
    capacity_usize: usize,
    capacity_mask: u64,
    fixed_records: bool,
}

impl ClaimPointers {
    #[inline(always)]
    fn header_ptr(self) -> *const Header {
        self.header as *const Header
    }

    #[inline(always)]
    fn slots_base_ptr(self) -> *mut SlotMeta {
        self.slots_base as *mut SlotMeta
    }

    #[inline(always)]
    fn payload_base_ptr(self) -> *mut u8 {
        self.payload_base as *mut u8
    }
}

pub struct ClaimedMessage<'a> {
    _ring: &'a SharedRing,
    ptrs: ClaimPointers,
    slot: usize,
    index: usize,
    pos: u64,
    len: usize,
    released: bool,
}

pub struct ClaimedMessages<'a> {
    _ring: &'a SharedRing,
    ptrs: ClaimPointers,
    pos: u64,
    count: usize,
    released: bool,
}

unsafe impl Send for SharedRing {}
unsafe impl Sync for SharedRing {}

impl SharedRing {
    pub fn create(capacity: usize, slot_size: usize) -> Result<Self, String> {
        Self::create_with_layout(Layout::new(capacity, slot_size)?)
    }

    pub fn create_fixed(capacity: usize, record_size: usize) -> Result<Self, String> {
        Self::create_with_layout(Layout::new_fixed(capacity, record_size)?)
    }

    fn create_with_layout(layout: Layout) -> Result<Self, String> {
        let memory =
            SharedMemory::create_ring(layout.total_len, layout.payload_offset, layout.mirror_len)?;
        unsafe {
            initialize_region(memory.base_ptr(), &layout);
        }
        Ok(Self { memory, layout })
    }

    pub fn open(name: &str, capacity: usize, slot_size: usize) -> Result<Self, String> {
        Self::open_with_layout(name, Layout::new(capacity, slot_size)?)
    }

    pub fn open_fixed(name: &str, capacity: usize, record_size: usize) -> Result<Self, String> {
        Self::open_with_layout(name, Layout::new_fixed(capacity, record_size)?)
    }

    fn open_with_layout(name: &str, layout: Layout) -> Result<Self, String> {
        let memory = SharedMemory::open_ring(
            name,
            layout.total_len,
            layout.payload_offset,
            layout.mirror_len,
        )?;
        unsafe {
            let header = &*header_ptr(memory.base_ptr(), &layout);
            validate_header(header, &layout)?;
        }
        Ok(Self { memory, layout })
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
        unsafe { &*header_ptr(self.memory.base_ptr(), &self.layout) }
    }

    #[inline(always)]
    pub fn is_closed(&self) -> bool {
        is_closed_fast(self.header())
    }

    pub fn close(&self) {
        unsafe {
            close_header(header_ptr(self.memory.base_ptr(), &self.layout));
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
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        unsafe {
            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_fast(header) {
                return TryPut::Closed;
            }
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            let mut pos = header.enqueue_pos.value.load(Ordering::Relaxed);
            debug_assert!(capacity >= 2);
            loop {
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = (seq as i64).wrapping_sub(pos as i64);
                if diff == 0 {
                    match header.enqueue_pos.value.compare_exchange_weak(
                        pos,
                        pos + 1,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            if payload_size > 0 {
                                let payload_base = base.add(self.layout.payload_offset);
                                std::ptr::copy_nonoverlapping(
                                    source,
                                    payload_base.add(index * slot_size),
                                    payload_size,
                                );
                            }
                            slot.len.store(payload_size as u32, Ordering::Relaxed);
                            slot.sequence.store(pos + 1, Ordering::Release);
                            notify_consumers(header);
                            return TryPut::Stored;
                        }
                        Err(observed) => {
                            pos = observed;
                        }
                    }
                } else if diff < 0 {
                    return if is_closed_fast(header) {
                        TryPut::Closed
                    } else {
                        TryPut::Full
                    };
                } else {
                    // Another producer already claimed and published `pos`; reload fresh cursor
                    // immediately without stalling on an x86-64 `pause`.
                    pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                }
            }
        }
    }

    #[inline]
    pub unsafe fn try_put_fixed_from_ptr(&self, source: *const u8) -> TryPut {
        let slot_size = self.layout.slot_size;
        let capacity = self.layout.capacity as u64;
        let capacity_mask = self.layout.capacity_mask;
        unsafe {
            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_fast(header) {
                return TryPut::Closed;
            }
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            let payload_base = base.add(self.layout.payload_offset);
            let mut pos = header.enqueue_pos.value.load(Ordering::Relaxed);
            debug_assert!(capacity >= 2);
            loop {
                let index = ring_index(pos, capacity, capacity_mask);
                let slot = &*slots_base.add(index);
                let seq = slot.sequence.load(Ordering::Acquire);
                let diff = (seq as i64).wrapping_sub(pos as i64);
                if diff == 0 {
                    match header.enqueue_pos.value.compare_exchange_weak(
                        pos,
                        pos + 1,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => {
                            std::ptr::copy_nonoverlapping(
                                source,
                                payload_base.add(index * slot_size),
                                slot_size,
                            );
                            slot.sequence.store(pos + 1, Ordering::Release);
                            notify_consumers(header);
                            return TryPut::Stored;
                        }
                        Err(observed) => {
                            pos = observed;
                        }
                    }
                } else if diff < 0 {
                    return if is_closed_fast(header) {
                        TryPut::Closed
                    } else {
                        TryPut::Full
                    };
                } else {
                    pos = header.enqueue_pos.value.load(Ordering::Relaxed);
                }
            }
        }
    }

    /// Claims up to `max_messages` consecutive producer slots via CAS on `enqueue_pos`.
    /// Fixes the stale-cursor race (`diff > 0` when `claim_count == 0`) by reloading
    /// `enqueue_pos` instead of falsely reporting `Full`.
    #[inline(always)]
    unsafe fn claim_put_slots(&self, max_messages: usize) -> Result<(u64, usize), TryPutMany> {
        debug_assert_ne!(max_messages, 0);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            if is_closed_fast(header) {
                return Err(TryPutMany::Closed);
            }
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            let mut pos = header.enqueue_pos.value.load(Ordering::Relaxed);
            debug_assert!(capacity >= 2);
            loop {
                let mut claim_count = 0usize;
                let mut current = pos;
                let mut index = ring_index(pos, capacity, capacity_mask);
                let mut stale_head = false;

                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = (seq as i64).wrapping_sub(current as i64);
                    if diff == 0 {
                        claim_count += 1;
                        current += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        if claim_count == 0 {
                            stale_head = true;
                        }
                        break;
                    }
                }

                if stale_head {
                    let fresh = header.enqueue_pos.value.load(Ordering::Relaxed);
                    if fresh == pos {
                        if is_closed_fast(header) {
                            return Err(TryPutMany::Closed);
                        }
                        spin_loop();
                    }
                    pos = fresh;
                    continue;
                }

                if claim_count == 0 {
                    return Err(if is_closed_fast(header) {
                        TryPutMany::Closed
                    } else {
                        TryPutMany::Full
                    });
                }

                match header.enqueue_pos.value.compare_exchange_weak(
                    pos,
                    current,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return Ok((pos, claim_count)),
                    Err(observed) => {
                        pos = observed;
                    }
                }
            }
        }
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
        write_len_meta: bool,
    ) -> TryPutMany {
        if max_messages == 0 {
            return self.try_put_empty();
        }
        let slot_size = self.layout.slot_size;
        debug_assert!(stride <= slot_size);
        unsafe {
            let (pos, claim_count) = match self.claim_put_slots(max_messages) {
                Ok(claimed) => claimed,
                Err(err) => return err,
            };
            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            let payload_base = base.add(self.layout.payload_offset);
            let capacity_usize = self.layout.capacity;
            let index = ring_index(pos, capacity_usize as u64, self.layout.capacity_mask);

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
                publish_claimed_slots(
                    slots_base,
                    pos,
                    index,
                    capacity_usize,
                    stride as u32,
                    claim_count,
                    write_len_meta,
                );
            } else if stride == 0 {
                publish_claimed_slots(
                    slots_base,
                    pos,
                    index,
                    capacity_usize,
                    0,
                    claim_count,
                    write_len_meta,
                );
            } else {
                let mut src = source;
                let mut seq = pos + 1;
                let first = (capacity_usize - index).min(claim_count);
                for offset in 0..first {
                    let slot_idx = index + offset;
                    std::ptr::copy_nonoverlapping(
                        src,
                        payload_base.add(slot_idx * slot_size),
                        stride,
                    );
                    src = src.add(stride);
                    let slot = &*slots_base.add(slot_idx);
                    if write_len_meta {
                        slot.len.store(stride as u32, Ordering::Relaxed);
                    }
                    slot.sequence.store(seq, Ordering::Release);
                    seq += 1;
                }
                let second = claim_count - first;
                for slot_idx in 0..second {
                    std::ptr::copy_nonoverlapping(
                        src,
                        payload_base.add(slot_idx * slot_size),
                        stride,
                    );
                    src = src.add(stride);
                    let slot = &*slots_base.add(slot_idx);
                    if write_len_meta {
                        slot.len.store(stride as u32, Ordering::Relaxed);
                    }
                    slot.sequence.store(seq, Ordering::Release);
                    seq += 1;
                }
            }

            notify_consumers(header);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_from_slices(
        &self,
        slices: &[(usize, usize)],
        write_len_meta: bool,
    ) -> TryPutMany {
        if slices.is_empty() {
            return self.try_put_empty();
        }
        unsafe {
            let (pos, claim_count) = match self.claim_put_slots(slices.len()) {
                Ok(claimed) => claimed,
                Err(err) => return err,
            };
            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            let payload_base = base.add(self.layout.payload_offset);
            let slot_size = self.layout.slot_size;
            let capacity_usize = self.layout.capacity;
            let index = ring_index(pos, capacity_usize as u64, self.layout.capacity_mask);

            let mut seq = pos + 1;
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
                let slot = &*slots_base.add(slot_idx);
                if write_len_meta {
                    slot.len.store(len as u32, Ordering::Relaxed);
                }
                slot.sequence.store(seq, Ordering::Release);
                seq += 1;
            }
            for (slot_idx, &(src_addr, len)) in slices[first..claim_count].iter().enumerate() {
                if len > 0 {
                    std::ptr::copy_nonoverlapping(
                        src_addr as *const u8,
                        payload_base.add(slot_idx * slot_size),
                        len,
                    );
                }
                let slot = &*slots_base.add(slot_idx);
                if write_len_meta {
                    slot.len.store(len as u32, Ordering::Relaxed);
                }
                slot.sequence.store(seq, Ordering::Release);
                seq += 1;
            }

            notify_consumers(header);
            TryPutMany::Stored(claim_count)
        }
    }

    pub unsafe fn try_put_many_repeated_from_ptr(
        &self,
        source: *const u8,
        payload_size: usize,
        max_messages: usize,
        write_len_meta: bool,
    ) -> TryPutMany {
        if max_messages == 0 {
            return self.try_put_empty();
        }
        unsafe {
            let (pos, claim_count) = match self.claim_put_slots(max_messages) {
                Ok(claimed) => claimed,
                Err(err) => return err,
            };
            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            let payload_base = base.add(self.layout.payload_offset);
            let slot_size = self.layout.slot_size;
            let capacity_usize = self.layout.capacity;
            let index = ring_index(pos, capacity_usize as u64, self.layout.capacity_mask);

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
                publish_claimed_slots(
                    slots_base,
                    pos,
                    index,
                    capacity_usize,
                    payload_size as u32,
                    claim_count,
                    write_len_meta,
                );
            } else {
                let mut seq = pos + 1;
                let first = (capacity_usize - index).min(claim_count);
                for offset in 0..first {
                    let slot_idx = index + offset;
                    if payload_size > 0 {
                        std::ptr::copy_nonoverlapping(
                            source,
                            payload_base.add(slot_idx * slot_size),
                            payload_size,
                        );
                    }
                    let slot = &*slots_base.add(slot_idx);
                    if write_len_meta {
                        slot.len.store(payload_size as u32, Ordering::Relaxed);
                    }
                    slot.sequence.store(seq, Ordering::Release);
                    seq += 1;
                }
                let second = claim_count - first;
                for slot_idx in 0..second {
                    if payload_size > 0 {
                        std::ptr::copy_nonoverlapping(
                            source,
                            payload_base.add(slot_idx * slot_size),
                            payload_size,
                        );
                    }
                    let slot = &*slots_base.add(slot_idx);
                    if write_len_meta {
                        slot.len.store(payload_size as u32, Ordering::Relaxed);
                    }
                    slot.sequence.store(seq, Ordering::Release);
                    seq += 1;
                }
            }

            notify_consumers(header);
            TryPutMany::Stored(claim_count)
        }
    }

    #[inline]
    pub fn try_claim_get(&self, fixed_records: bool) -> TryGetClaim<'_> {
        match self.try_claim_get_raw(fixed_records) {
            Ok(raw) => TryGetClaim::Loaded(ClaimedMessage {
                _ring: self,
                ptrs: self.claim_pointers(fixed_records),
                slot: raw.slot_addr,
                index: raw.index,
                pos: raw.pos,
                len: raw.len,
                released: false,
            }),
            Err(TryGetInto::Empty) => TryGetClaim::Empty,
            Err(TryGetInto::Closed) => TryGetClaim::Closed,
            Err(TryGetInto::Loaded(_) | TryGetInto::PayloadTooLarge(_)) => unreachable!(),
        }
    }

    #[inline]
    pub(crate) fn try_claim_get_raw(
        &self,
        fixed_records: bool,
    ) -> Result<RawMpmcReadClaim, TryGetInto> {
        self.try_claim_get_raw_checked(fixed_records, None)
    }

    #[inline]
    pub(crate) fn try_claim_get_raw_checked(
        &self,
        fixed_records: bool,
        max_len: Option<usize>,
    ) -> Result<RawMpmcReadClaim, TryGetInto> {
        let ptrs = self.claim_pointers(fixed_records);
        let header = unsafe { &*ptrs.header_ptr() };
        // Read `closed` before probing slots; see `is_closed_acquire`.
        let closed_before = is_closed_acquire(header);
        let mut pos = header.dequeue_pos.value.load(Ordering::Relaxed);
        loop {
            let index = ring_index(pos, ptrs.capacity, ptrs.capacity_mask);
            let slot_ptr = unsafe { ptrs.slots_base_ptr().add(index) };
            let slot = unsafe { &*slot_ptr };
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = (seq as i64).wrapping_sub((pos + 1) as i64);
            if diff == 0 {
                let len = if fixed_records {
                    ptrs.slot_size
                } else {
                    slot.len.load(Ordering::Relaxed) as usize
                };
                if let Some(limit) = max_len {
                    if len > limit {
                        // Verify `pos` is still the live head before reporting an error
                        // without consuming, in case another consumer already took `pos`.
                        let head_now = header.dequeue_pos.value.load(Ordering::Acquire);
                        if head_now != pos {
                            pos = head_now;
                            continue;
                        }
                        return Err(TryGetInto::PayloadTooLarge(len));
                    }
                }
                match header.dequeue_pos.value.compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let ptr_addr =
                            unsafe { ptrs.payload_base_ptr().add(index * ptrs.slot_size) } as usize;
                        return Ok(RawMpmcReadClaim {
                            slot_addr: slot_ptr as usize,
                            index,
                            pos,
                            ptr_addr,
                            len,
                        });
                    }
                    Err(observed) => {
                        pos = observed;
                    }
                }
            } else if diff < 0 {
                return Err(if closed_before {
                    TryGetInto::Closed
                } else {
                    TryGetInto::Empty
                });
            } else {
                pos = header.dequeue_pos.value.load(Ordering::Relaxed);
            }
        }
    }

    #[inline]
    pub(crate) unsafe fn release_get_raw(&self, slot_addr: usize, pos: u64) {
        unsafe {
            let slot = &*(slot_addr as *mut SlotMeta);
            slot.sequence
                .store(pos + self.layout.capacity as u64, Ordering::Release);
            notify_producers(self.header());
        }
    }

    #[inline]
    pub unsafe fn try_get_into_ptr(
        &self,
        target: *mut u8,
        max_len: usize,
        fixed_records: bool,
    ) -> TryGetInto {
        let raw = match self.try_claim_get_raw_checked(fixed_records, Some(max_len)) {
            Ok(raw) => raw,
            Err(err) => return err,
        };
        let len = raw.len;
        if len > 0 {
            unsafe {
                std::ptr::copy_nonoverlapping(raw.ptr_addr as *const u8, target, len);
            }
        }
        unsafe {
            self.release_get_raw(raw.slot_addr, raw.pos);
        }
        TryGetInto::Loaded(len)
    }

    #[inline(always)]
    unsafe fn claim_get_slots(
        &self,
        max_messages: usize,
        checked_stride_limit: Option<usize>,
    ) -> Result<(u64, usize), TryGetMany> {
        debug_assert_ne!(max_messages, 0);
        let capacity_usize = self.layout.capacity;
        let capacity = capacity_usize as u64;
        let capacity_mask = self.layout.capacity_mask;
        let max_claim = max_messages.min(capacity_usize);
        unsafe {
            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            // Read `closed` before probing slots; see `is_closed_acquire`.
            let closed_before = is_closed_acquire(header);
            let mut pos = header.dequeue_pos.value.load(Ordering::Relaxed);
            'retry: loop {
                let mut claim_count = 0usize;
                let mut expected_seq = pos + 1;
                let mut index = ring_index(pos, capacity, capacity_mask);
                let mut stale_head = false;

                while claim_count < max_claim {
                    let slot = &*slots_base.add(index);
                    let seq = slot.sequence.load(Ordering::Acquire);
                    let diff = (seq as i64).wrapping_sub(expected_seq as i64);
                    if diff == 0 {
                        if let Some(limit) = checked_stride_limit {
                            let len = slot.len.load(Ordering::Relaxed) as usize;
                            if len > limit {
                                if claim_count == 0 {
                                    // Verify `pos` is still the live head before reporting an error
                                    // without consuming, in case another consumer already took `pos`.
                                    #[cfg(test)]
                                    crate::test_hooks::before_oversize_recheck();
                                    let head_now = header.dequeue_pos.value.load(Ordering::Acquire);
                                    if head_now != pos {
                                        pos = head_now;
                                        continue 'retry;
                                    }
                                    return Err(TryGetMany::PayloadTooLarge(len));
                                }
                                break;
                            }
                        }
                        claim_count += 1;
                        expected_seq += 1;
                        index = advance_ring_index(index, capacity_usize);
                    } else if diff < 0 {
                        break;
                    } else {
                        if claim_count == 0 {
                            stale_head = true;
                        }
                        break;
                    }
                }

                if stale_head {
                    let fresh = header.dequeue_pos.value.load(Ordering::Relaxed);
                    if fresh == pos {
                        if closed_before {
                            return Err(TryGetMany::Closed);
                        }
                        spin_loop();
                    }
                    pos = fresh;
                    continue;
                }

                if claim_count == 0 {
                    return Err(if closed_before {
                        TryGetMany::Closed
                    } else {
                        TryGetMany::Empty
                    });
                }

                match header.dequeue_pos.value.compare_exchange_weak(
                    pos,
                    expected_seq - 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return Ok((pos, claim_count)),
                    Err(observed) => {
                        pos = observed;
                    }
                }
            }
        }
    }

    pub fn try_get_many_claim(
        &self,
        max_messages: usize,
        fixed_records: bool,
    ) -> TryGetManyClaim<'_> {
        let ptrs = self.claim_pointers(fixed_records);
        if max_messages == 0 {
            return TryGetManyClaim::Loaded(ClaimedMessages {
                _ring: self,
                ptrs,
                pos: 0,
                count: 0,
                released: true,
            });
        }
        match unsafe { self.claim_get_slots(max_messages, None) } {
            Ok((pos, count)) => TryGetManyClaim::Loaded(ClaimedMessages {
                _ring: self,
                ptrs,
                pos,
                count,
                released: false,
            }),
            Err(TryGetMany::Empty) => TryGetManyClaim::Empty,
            Err(TryGetMany::Closed) => TryGetManyClaim::Closed,
            Err(TryGetMany::PayloadTooLarge(_) | TryGetMany::Loaded(_)) => unreachable!(),
        }
    }

    #[inline]
    unsafe fn mpmc_lengths_all_equal(
        slots_base: *const SlotMeta,
        capacity: usize,
        start_index: usize,
        count: usize,
        expected_len: u32,
    ) -> bool {
        let first = (capacity - start_index).min(count);
        for i in 0..first {
            let slot = unsafe { &*slots_base.add(start_index + i) };
            if slot.len.load(Ordering::Relaxed) != expected_len {
                return false;
            }
        }
        let second = count - first;
        for i in 0..second {
            let slot = unsafe { &*slots_base.add(i) };
            if slot.len.load(Ordering::Relaxed) != expected_len {
                return false;
            }
        }
        true
    }

    pub unsafe fn try_get_batch_into_ptr(
        &self,
        target: *mut u8,
        target_stride: usize,
        lengths_out: Option<*mut u64>,
        check_stride: bool,
        fixed_records: bool,
        max_messages: usize,
    ) -> TryGetMany {
        if max_messages == 0 {
            return TryGetMany::Loaded(0);
        }
        let slot_size = self.layout.slot_size;
        let stride_limit = if !fixed_records && check_stride && target_stride < slot_size {
            Some(target_stride)
        } else {
            None
        };

        unsafe {
            let (pos, claim_count) = match self.claim_get_slots(max_messages, stride_limit) {
                Ok(claimed) => claimed,
                Err(err) => return err,
            };

            let base = self.memory.base_ptr();
            let header = &*header_ptr(base, &self.layout);
            let slots_base = base.add(self.layout.slots_offset) as *mut SlotMeta;
            let payload_base = base.add(self.layout.payload_offset);
            let capacity_usize = self.layout.capacity;
            let capacity = capacity_usize as u64;
            let index = ring_index(pos, capacity, self.layout.capacity_mask);

            if fixed_records
                || (target_stride == slot_size
                    && Self::mpmc_lengths_all_equal(
                        slots_base,
                        capacity_usize,
                        index,
                        claim_count,
                        slot_size as u32,
                    ))
            {
                copy_slots_from_ring(
                    payload_base,
                    slot_size,
                    capacity_usize,
                    index,
                    target,
                    claim_count,
                    self.memory.is_mirrored(),
                );
                if let Some(lengths_ptr) = lengths_out {
                    fill_fixed_u64_lengths(lengths_ptr, claim_count, slot_size as u64);
                }
                release_claimed_slots(slots_base, pos, index, capacity_usize, claim_count);
                notify_producers(header);
                return TryGetMany::Loaded(claim_count);
            }

            // Variable-length copy (slot-strided, checked-packed, or unchecked truncated).
            let mut dst = target;
            let mut rel_seq = pos + capacity;
            let first = (capacity_usize - index).min(claim_count);
            if let Some(lengths_ptr) = lengths_out {
                let mut lptr = lengths_ptr;
                for offset in 0..first {
                    let slot_idx = index + offset;
                    let slot = &*slots_base.add(slot_idx);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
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
                    slot.sequence.store(rel_seq, Ordering::Release);
                    rel_seq += 1;
                }
                let second = claim_count - first;
                for slot_idx in 0..second {
                    let slot = &*slots_base.add(slot_idx);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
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
                    slot.sequence.store(rel_seq, Ordering::Release);
                    rel_seq += 1;
                }
            } else {
                for offset in 0..first {
                    let slot_idx = index + offset;
                    let slot = &*slots_base.add(slot_idx);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
                    let copy_len = len.min(target_stride);
                    if copy_len > 0 {
                        std::ptr::copy_nonoverlapping(
                            payload_base.add(slot_idx * slot_size),
                            dst,
                            copy_len,
                        );
                    }
                    dst = dst.add(target_stride);
                    slot.sequence.store(rel_seq, Ordering::Release);
                    rel_seq += 1;
                }
                let second = claim_count - first;
                for slot_idx in 0..second {
                    let slot = &*slots_base.add(slot_idx);
                    let len = slot.len.load(Ordering::Relaxed) as usize;
                    let copy_len = len.min(target_stride);
                    if copy_len > 0 {
                        std::ptr::copy_nonoverlapping(
                            payload_base.add(slot_idx * slot_size),
                            dst,
                            copy_len,
                        );
                    }
                    dst = dst.add(target_stride);
                    slot.sequence.store(rel_seq, Ordering::Release);
                    rel_seq += 1;
                }
            }

            notify_producers(header);
            TryGetMany::Loaded(claim_count)
        }
    }

    #[inline(always)]
    fn claim_pointers(&self, fixed_records: bool) -> ClaimPointers {
        let base = self.memory.base_ptr();
        ClaimPointers {
            header: unsafe { header_ptr(base, &self.layout) } as usize,
            slots_base: unsafe { base.add(self.layout.slots_offset) } as usize,
            payload_base: unsafe { base.add(self.layout.payload_offset) } as usize,
            slot_size: self.layout.slot_size,
            capacity: self.layout.capacity as u64,
            capacity_usize: self.layout.capacity,
            capacity_mask: self.layout.capacity_mask,
            fixed_records,
        }
    }
}

impl ClaimedMessage<'_> {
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
        unsafe {
            let slot = &*(self.slot as *mut SlotMeta);
            slot.sequence
                .store(self.pos + self.ptrs.capacity, Ordering::Release);
            notify_producers(self.ptrs.header_ptr());
        }
        self.released = true;
    }
}

impl Drop for ClaimedMessage<'_> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

impl ClaimedMessages<'_> {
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
            let len = if self.ptrs.fixed_records {
                self.ptrs.slot_size
            } else {
                (*self.ptrs.slots_base_ptr().add(index))
                    .len
                    .load(Ordering::Relaxed) as usize
            };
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
        let index = ring_index(self.pos, self.ptrs.capacity, self.ptrs.capacity_mask);
        unsafe {
            release_claimed_slots(
                self.ptrs.slots_base_ptr(),
                self.pos,
                index,
                self.ptrs.capacity_usize,
                self.count,
            );
            notify_producers(self.ptrs.header_ptr());
        }
        self.released = true;
    }
}

impl Drop for ClaimedMessages<'_> {
    #[inline]
    fn drop(&mut self) {
        self.release();
    }
}

#[inline(always)]
pub(crate) unsafe fn copy_slots_into_ring(
    payload_base: *mut u8,
    slot_size: usize,
    capacity: usize,
    index: usize,
    source: *const u8,
    count: usize,
    mirrored: bool,
) {
    debug_assert!(count <= capacity);
    let total_bytes = count * slot_size;
    if total_bytes == 0 {
        return;
    }
    unsafe {
        if mirrored || index + count <= capacity {
            std::ptr::copy_nonoverlapping(source, payload_base.add(index * slot_size), total_bytes);
        } else {
            let first_slots = capacity - index;
            let first_bytes = first_slots * slot_size;
            std::ptr::copy_nonoverlapping(source, payload_base.add(index * slot_size), first_bytes);
            std::ptr::copy_nonoverlapping(
                source.add(first_bytes),
                payload_base,
                total_bytes - first_bytes,
            );
        }
    }
}

#[inline(always)]
pub(crate) unsafe fn copy_slots_from_ring(
    payload_base: *const u8,
    slot_size: usize,
    capacity: usize,
    index: usize,
    target: *mut u8,
    count: usize,
    mirrored: bool,
) {
    debug_assert!(count <= capacity);
    let total_bytes = count * slot_size;
    if total_bytes == 0 {
        return;
    }
    unsafe {
        if mirrored || index + count <= capacity {
            std::ptr::copy_nonoverlapping(payload_base.add(index * slot_size), target, total_bytes);
        } else {
            let first_slots = capacity - index;
            let first_bytes = first_slots * slot_size;
            std::ptr::copy_nonoverlapping(payload_base.add(index * slot_size), target, first_bytes);
            std::ptr::copy_nonoverlapping(
                payload_base,
                target.add(first_bytes),
                total_bytes - first_bytes,
            );
        }
    }
}

#[inline(always)]
pub(crate) unsafe fn copy_repeated_into_ring(
    payload_base: *mut u8,
    slot_size: usize,
    capacity: usize,
    index: usize,
    source: *const u8,
    count: usize,
    mirrored: bool,
) {
    debug_assert!(count <= capacity);
    if count == 0 || slot_size == 0 {
        return;
    }
    unsafe {
        if mirrored || index + count <= capacity {
            fill_repeated_records(
                payload_base.add(index * slot_size),
                source,
                slot_size,
                count,
            );
        } else {
            let first_slots = capacity - index;
            fill_repeated_records(
                payload_base.add(index * slot_size),
                source,
                slot_size,
                first_slots,
            );
            fill_repeated_records(payload_base, source, slot_size, count - first_slots);
        }
    }
}

/// Doubling `memcpy` fill: copies 1 record, then 2, 4, 8, ... so repeating a 64B record
/// 8192 times executes 13 vector `memcpy` calls instead of 8192 small copies.
#[inline(always)]
unsafe fn fill_repeated_records(
    target: *mut u8,
    source: *const u8,
    record_size: usize,
    count: usize,
) {
    if count == 0 || record_size == 0 {
        return;
    }
    unsafe {
        std::ptr::copy_nonoverlapping(source, target, record_size);
        let mut filled = 1usize;
        let mut dst = target.add(record_size);
        while filled < count {
            let step = filled.min(count - filled);
            let step_bytes = step * record_size;
            std::ptr::copy_nonoverlapping(target, dst, step_bytes);
            filled += step;
            dst = dst.add(step_bytes);
        }
    }
}

#[inline(always)]
unsafe fn publish_claimed_slots(
    slots_base: *mut SlotMeta,
    pos: u64,
    index: usize,
    capacity: usize,
    payload_len: u32,
    count: usize,
    write_len_meta: bool,
) {
    let mut seq = pos + 1;
    let first = (capacity - index).min(count);
    unsafe {
        if write_len_meta {
            for offset in 0..first {
                let slot = &*slots_base.add(index + offset);
                slot.len.store(payload_len, Ordering::Relaxed);
                slot.sequence.store(seq, Ordering::Release);
                seq += 1;
            }
            for slot_idx in 0..(count - first) {
                let slot = &*slots_base.add(slot_idx);
                slot.len.store(payload_len, Ordering::Relaxed);
                slot.sequence.store(seq, Ordering::Release);
                seq += 1;
            }
        } else {
            for offset in 0..first {
                (*slots_base.add(index + offset))
                    .sequence
                    .store(seq, Ordering::Release);
                seq += 1;
            }
            for slot_idx in 0..(count - first) {
                (*slots_base.add(slot_idx))
                    .sequence
                    .store(seq, Ordering::Release);
                seq += 1;
            }
        }
    }
}

#[inline(always)]
unsafe fn release_claimed_slots(
    slots_base: *mut SlotMeta,
    pos: u64,
    index: usize,
    capacity: usize,
    count: usize,
) {
    let mut seq = pos + capacity as u64;
    let first = (capacity - index).min(count);
    unsafe {
        for offset in 0..first {
            (*slots_base.add(index + offset))
                .sequence
                .store(seq, Ordering::Release);
            seq += 1;
        }
        for slot_idx in 0..(count - first) {
            (*slots_base.add(slot_idx))
                .sequence
                .store(seq, Ordering::Release);
            seq += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(loom))]
    use super::*;
    #[cfg(not(loom))]
    use crate::sync::thread;
    #[cfg(not(loom))]
    use std::sync::Arc;

    #[cfg(not(any(miri, loom)))]
    #[test]
    fn mpmc_batch_round_trips_across_mirrored_wraparound() {
        let ring = SharedRing::create(256, 64).expect("ring");
        assert!(ring.memory.is_mirrored());

        let batch: Vec<u8> = (0..200u8).flat_map(|i| [i; 64]).collect();
        let mut out = vec![0u8; 200 * 64];

        for _ in 0..5 {
            let stored = unsafe { ring.try_put_batch_from_ptr(batch.as_ptr(), 64, 200, true) };
            assert_eq!(stored, TryPutMany::Stored(200));

            let loaded = unsafe {
                ring.try_get_batch_into_ptr(out.as_mut_ptr(), 64, None, true, false, 200)
            };
            assert_eq!(loaded, TryGetMany::Loaded(200));
            assert_eq!(out, batch);
        }
    }

    #[cfg(not(loom))]
    #[test]
    fn mpmc_concurrent_batch_producers_never_spuriously_report_full() {
        let ring = Arc::new(SharedRing::create(1024, 16).expect("ring"));
        let mut handles = Vec::new();
        for tid in 0..4u8 {
            let r = Arc::clone(&ring);
            handles.push(thread::spawn(move || {
                let buf = [tid; 16 * 8];
                for _ in 0..16 {
                    let res = unsafe { r.try_put_batch_from_ptr(buf.as_ptr(), 16, 8, true) };
                    assert_eq!(res, TryPutMany::Stored(8));
                }
            }));
        }
        for h in handles {
            h.join().expect("producer join");
        }
        assert_eq!(ring.qsize(), 512);
    }
}
