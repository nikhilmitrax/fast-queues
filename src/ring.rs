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

pub enum TryGet {
    Loaded(Vec<u8>),
    Empty,
    Closed,
}

pub enum TryGetClaim<'a> {
    Loaded(ClaimedMessage<'a>),
    Empty,
    Closed,
}

pub struct ClaimedMessage<'a> {
    ring: &'a SharedRing,
    index: usize,
    pos: u64,
    len: usize,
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
                        .is_ok()
                    {
                        let payload = payload_ptr(self.base(), &self.layout, index);
                        std::ptr::copy_nonoverlapping(data.as_ptr(), payload, data.len());
                        slot.len.store(data.len() as u32, Ordering::Relaxed);
                        slot.sequence.store(pos + 1, Ordering::Release);
                        return TryPut::Stored;
                    }
                } else if diff < 0 {
                    return TryPut::Full;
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

    fn header(&self) -> *mut Header {
        unsafe { header_ptr(self.base(), &self.layout) }
    }

    fn base(&self) -> *mut u8 {
        unsafe { self.memory.as_mut_slice().as_mut_ptr() }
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

impl Drop for ClaimedMessage<'_> {
    fn drop(&mut self) {
        self.release();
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
}
