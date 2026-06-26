use std::mem::{align_of, size_of};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8};

pub const MAGIC: u64 = 0x4641_5354_4d50_5131;
pub const VERSION: u32 = 1;
pub const CACHE_LINE: usize = 64;

#[repr(C, align(64))]
pub struct Header {
    pub magic: u64,
    pub version: u32,
    pub capacity: u32,
    pub slot_size: u32,
    pub flags: u32,
    pub enqueue_pos: PaddedAtomicU64,
    pub dequeue_pos: PaddedAtomicU64,
    pub closed: AtomicU8,
    pub reserved: [u8; 63],
}

#[repr(C, align(64))]
pub struct PaddedAtomicU64 {
    pub value: AtomicU64,
    pub pad: [u8; 56],
}

#[repr(C, align(64))]
pub struct SlotMeta {
    pub sequence: AtomicU64,
    pub len: AtomicU32,
    pub reserved: [u8; 52],
}

pub struct Layout {
    pub capacity: usize,
    pub capacity_mask: u64,
    pub slot_size: usize,
    pub header_offset: usize,
    pub slots_offset: usize,
    pub payload_offset: usize,
    pub total_len: usize,
}

impl Layout {
    pub fn new(capacity: usize, slot_size: usize) -> Result<Self, String> {
        if capacity == 0 {
            return Err("capacity must be greater than 0".to_string());
        }
        if capacity > u32::MAX as usize {
            return Err("capacity must fit in u32".to_string());
        }
        if slot_size == 0 {
            return Err("slot_size must be greater than 0".to_string());
        }
        if slot_size > u32::MAX as usize {
            return Err("slot_size must fit in u32".to_string());
        }
        let header_offset = 0;
        let slots_offset = align_up(size_of::<Header>(), align_of::<SlotMeta>());
        let slots_len = checked_mul(capacity, size_of::<SlotMeta>())?;
        let payload_offset = align_up(slots_offset + slots_len, CACHE_LINE);
        let payload_len = checked_mul(capacity, slot_size)?;
        let total_len = payload_offset
            .checked_add(payload_len)
            .ok_or_else(|| "shared memory size overflow".to_string())?;
        Ok(Self {
            capacity,
            capacity_mask: power_of_two_capacity_mask(capacity as u64),
            slot_size,
            header_offset,
            slots_offset,
            payload_offset,
            total_len,
        })
    }
}

pub unsafe fn initialize_region(base: *mut u8, layout: &Layout) {
    let header = base.add(layout.header_offset) as *mut Header;
    header.write(Header {
        magic: MAGIC,
        version: VERSION,
        capacity: layout.capacity as u32,
        slot_size: layout.slot_size as u32,
        flags: 0,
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
    for index in 0..layout.capacity {
        let slot = slot_meta_ptr(base, layout, index);
        slot.write(SlotMeta {
            sequence: AtomicU64::new(index as u64),
            len: AtomicU32::new(0),
            reserved: [0; 52],
        });
    }
}

#[inline(always)]
pub unsafe fn header_ptr(base: *mut u8, layout: &Layout) -> *mut Header {
    base.add(layout.header_offset) as *mut Header
}

#[inline(always)]
pub unsafe fn slot_meta_ptr(base: *mut u8, layout: &Layout, index: usize) -> *mut SlotMeta {
    (base.add(layout.slots_offset) as *mut SlotMeta).add(index)
}

#[inline(always)]
pub unsafe fn payload_ptr(base: *mut u8, layout: &Layout, index: usize) -> *mut u8 {
    base.add(layout.payload_offset + index * layout.slot_size)
}

pub fn validate_header(header: &Header, layout: &Layout) -> Result<(), String> {
    if header.magic != MAGIC {
        return Err("shared memory magic mismatch".to_string());
    }
    if header.version != VERSION {
        return Err("shared memory version mismatch".to_string());
    }
    if header.capacity as usize != layout.capacity {
        return Err("shared memory capacity mismatch".to_string());
    }
    if header.slot_size as usize != layout.slot_size {
        return Err("shared memory slot_size mismatch".to_string());
    }
    Ok(())
}

#[inline(always)]
pub(crate) fn power_of_two_capacity_mask(capacity: u64) -> u64 {
    if capacity > 1 && capacity.is_power_of_two() {
        capacity - 1
    } else {
        0
    }
}

#[inline(always)]
pub(crate) fn ring_index(pos: u64, capacity: u64, mask: u64) -> usize {
    if mask != 0 {
        (pos & mask) as usize
    } else {
        (pos % capacity) as usize
    }
}

#[inline(always)]
pub(crate) fn advance_ring_index(index: usize, capacity: usize) -> usize {
    let next = index + 1;
    if next == capacity {
        0
    } else {
        next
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
    fn layout_computes_total_length() {
        let layout = Layout::new(4, 128).expect("layout");
        assert!(layout.total_len >= 512);
        assert_eq!(layout.capacity, 4);
        assert_eq!(layout.capacity_mask, 3);
        assert_eq!(layout.slot_size, 128);

        let non_power = Layout::new(3, 128).expect("layout");
        assert_eq!(non_power.capacity_mask, 0);
    }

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

        let capacity_one_mask = power_of_two_capacity_mask(1);
        assert_eq!(capacity_one_mask, 0);
        assert_eq!(ring_index(13, 1, capacity_one_mask), 0);
    }
}
