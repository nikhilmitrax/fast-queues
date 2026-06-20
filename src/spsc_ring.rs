use crate::layout::{header_ptr, payload_ptr, slot_meta_ptr, validate_header, Header, Layout};
#[cfg(test)]
use crate::ring::TryGet;
use crate::ring::TryPut;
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

pub struct SpscRing {
    memory: SharedMemory,
    layout: Layout,
    cached_enqueue_pos: AtomicU64,
    cached_dequeue_pos: AtomicU64,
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
            cached_enqueue_pos: AtomicU64::new(0),
            cached_dequeue_pos: AtomicU64::new(0),
        })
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
        Ok(Self {
            memory,
            layout,
            cached_enqueue_pos: AtomicU64::new(0),
            cached_dequeue_pos: AtomicU64::new(0),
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

    pub fn try_claim_put(&self) -> SpscTryPutClaim<'_> {
        if self.is_closed() {
            return SpscTryPutClaim::Closed;
        }
        unsafe {
            let header = &*self.header();
            let enqueue_pos = header.enqueue_pos.value.load(Ordering::Relaxed);
            let mut dequeue_pos = self.cached_dequeue_pos.load(Ordering::Relaxed);
            if enqueue_pos.saturating_sub(dequeue_pos) >= self.layout.capacity as u64 {
                dequeue_pos = header.dequeue_pos.value.load(Ordering::Acquire);
                self.cached_dequeue_pos
                    .store(dequeue_pos, Ordering::Relaxed);
                if enqueue_pos.saturating_sub(dequeue_pos) >= self.layout.capacity as u64 {
                    return SpscTryPutClaim::Full;
                }
            }

            let index = (enqueue_pos % self.layout.capacity as u64) as usize;
            SpscTryPutClaim::Claimed(SpscClaimedSlot {
                ring: self,
                index,
                pos: enqueue_pos,
                published: false,
            })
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
            let header = &*self.header();
            let dequeue_pos = header.dequeue_pos.value.load(Ordering::Relaxed);
            let mut enqueue_pos = self.cached_enqueue_pos.load(Ordering::Relaxed);
            if dequeue_pos == enqueue_pos {
                enqueue_pos = header.enqueue_pos.value.load(Ordering::Acquire);
                self.cached_enqueue_pos
                    .store(enqueue_pos, Ordering::Relaxed);
                if dequeue_pos == enqueue_pos {
                    return SpscTryGetClaim::Empty;
                }
            }

            let index = (dequeue_pos % self.layout.capacity as u64) as usize;
            let slot = &*slot_meta_ptr(self.base(), &self.layout, index);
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

    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base(), &self.layout) }
    }

    fn base(&self) -> *mut u8 {
        unsafe { self.memory.as_mut_slice().as_mut_ptr() }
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
            let header = &*self.ring.header();
            header
                .enqueue_pos
                .value
                .store(self.pos + 1, Ordering::Release);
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
            let header = &*self.ring.header();
            header
                .dequeue_pos
                .value
                .store(self.pos + 1, Ordering::Release);
        }
        self.released = true;
    }
}

impl Drop for SpscClaimedMessage<'_> {
    fn drop(&mut self) {
        self.release();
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
}
