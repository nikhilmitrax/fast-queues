#![cfg(all(test, not(loom)))]

use crate::fixed_spsc_ring::{
    FixedSpscRing, FixedSpscTryGetClaim, FixedSpscTryGetManyClaim, FixedSpscTryPutClaim,
};
use crate::layout::{
    fill_fixed_u64_lengths, slot_meta_ptr, FixedLayout, Header, Layout, SlotMeta, SpscLayout,
};
use crate::ring::{
    copy_repeated_into_ring, copy_slots_from_ring, copy_slots_into_ring, SharedRing, TryGetClaim,
    TryGetFixedInto, TryGetInto, TryGetMany, TryGetManyClaim, TryGetManyFixedInto, TryPut,
    TryPutMany,
};
use crate::shared_memory::SharedMemory;
use crate::spsc_ring::{SpscRing, SpscTryGetClaim, SpscTryGetManyClaim, SpscTryPutClaim};
use crate::sync::{thread, AtomicUsize, Ordering};
use crate::test_hooks::{
    clear_oversize_recheck, reset_writable_prefaults, set_oversize_recheck, writable_prefaults,
};
use crate::wait::{run_wait_slice, ParkAttempt, WaitSliceOutcome};
use std::mem::size_of;
use std::ptr::addr_of;
use std::sync::Arc;

const ITERS: usize = if cfg!(miri) { 32 } else { 200 };

#[inline]
fn payload_checksum(pid: usize, seq: usize, len: usize) -> u8 {
    ((pid as u8).wrapping_mul(31))
        .wrapping_add((seq as u8).wrapping_mul(17))
        .wrapping_add((seq >> 8) as u8)
        .wrapping_add(len as u8)
        ^ 0x5A
}

fn fill_tagged_payload(buf: &mut [u8], pid: usize, seq: usize) {
    let len = buf.len();
    assert!(len >= 5);
    let seq_bytes = (seq as u16).to_le_bytes();
    buf[0] = pid as u8;
    buf[1] = seq_bytes[0];
    buf[2] = seq_bytes[1];
    buf[3] = len as u8;
    buf[4] = payload_checksum(pid, seq, len);
    for (idx, byte) in buf[5..].iter_mut().enumerate() {
        *byte = (pid as u8) ^ ((seq as u8).wrapping_add(idx as u8));
    }
}

fn verify_tagged_payload(slice: &[u8]) -> (usize, usize) {
    let len = slice.len();
    assert!(len >= 5, "unexpected short tagged payload length {len}");
    let pid = slice[0] as usize;
    let seq = u16::from_le_bytes([slice[1], slice[2]]) as usize;
    assert_eq!(slice[3] as usize, len, "payload length byte mismatch");
    assert_eq!(
        slice[4],
        payload_checksum(pid, seq, len),
        "payload checksum mismatch for pid={pid} seq={seq}"
    );
    for (idx, &byte) in slice[5..].iter().enumerate() {
        let expected = (pid as u8) ^ ((seq as u8).wrapping_add(idx as u8));
        assert_eq!(byte, expected, "payload body corrupted at byte {idx}");
    }
    (pid, seq)
}

fn run_with_unaligned_u64_out<R, F>(
    count: usize,
    align_rem: usize,
    canary: u8,
    f: F,
) -> (R, Vec<u64>)
where
    F: FnOnce(*mut u64) -> R,
{
    assert!(align_rem < 8);
    // Intentionally non-multiple-of-8 backing length (8 + count * 8 + 3) with at least
    // 1 prefix canary byte and 3 suffix canary bytes regardless of allocator base alignment.
    let total_bytes = 8 + count * 8 + 3;
    let mut buf = vec![canary; total_bytes];
    let base_addr = buf.as_ptr() as usize;
    let offset = (1..=8)
        .find(|&off| (base_addr + off) % 8 == align_rem)
        .expect("every residue mod 8 exists in 1..=8");
    let ptr = unsafe { buf.as_mut_ptr().add(offset) as *mut u64 };
    let result = f(ptr);
    assert!(
        buf[..offset].iter().all(|&b| b == canary),
        "prefix canary clobbered (count={count}, align_rem={align_rem})"
    );
    assert!(
        buf[offset + count * 8..].iter().all(|&b| b == canary),
        "suffix canary clobbered (count={count}, align_rem={align_rem})"
    );
    let decoded = buf[offset..offset + count * 8]
        .as_chunks::<8>()
        .0
        .iter()
        .copied()
        .map(u64::from_ne_bytes)
        .collect();
    (result, decoded)
}

fn check_header_padding_zero(header: &Header) {
    assert!(
        header._pad0.iter().all(|&b| b == 0),
        "Header::_pad0 clobbered"
    );
    assert!(
        header.enqueue_pos.pad.iter().all(|&b| b == 0),
        "Header::enqueue_pos.pad clobbered"
    );
    assert!(
        header.dequeue_pos.pad.iter().all(|&b| b == 0),
        "Header::dequeue_pos.pad clobbered"
    );
}

#[test]
fn zero_len_rejections_and_minimum_valid_sizes() {
    assert!(SharedRing::create(4, 0).is_err());
    assert!(SharedRing::create_fixed(4, 0).is_err());
    assert!(SharedRing::create(1, 8).is_err());
    assert!(SharedRing::create_fixed(1, 8).is_err());
    assert!(SharedRing::create(0, 8).is_err());

    assert!(SpscRing::create(4, 0).is_err());
    assert!(SpscRing::create(0, 8).is_err());

    assert!(FixedSpscRing::create(4, 0).is_err());
    assert!(FixedSpscRing::create(0, 8).is_err());

    // Capacity=1 and size=1 are valid on both SPSC ring types and wrap on every slot.
    let spsc = SpscRing::create(1, 1).expect("spsc cap=1");
    let empty: &[u8] = &[];
    for step in 0..5u8 {
        if step % 2 == 0 {
            assert_eq!(
                unsafe { spsc.try_put_from_ptr(empty.as_ptr(), 0) },
                TryPut::Stored
            );
            assert_eq!(
                unsafe { spsc.try_put_from_ptr(&step as *const u8, 1) },
                TryPut::Full
            );
            let mut out = 0xAAu8;
            assert_eq!(
                unsafe { spsc.try_get_into_ptr(&mut out as *mut u8, 1) },
                TryGetInto::Loaded(0)
            );
            assert_eq!(out, 0xAA);
        } else {
            assert_eq!(
                unsafe { spsc.try_put_from_ptr(&step as *const u8, 1) },
                TryPut::Stored
            );
            let mut out = 0u8;
            assert_eq!(
                unsafe { spsc.try_get_into_ptr(&mut out as *mut u8, 1) },
                TryGetInto::Loaded(1)
            );
            assert_eq!(out, step);
        }
    }

    let fixed = FixedSpscRing::create(1, 1).expect("fixed cap=1");
    for step in 10..15u8 {
        assert_eq!(
            unsafe { fixed.try_put_from_ptr(&step as *const u8) },
            TryPut::Stored
        );
        assert_eq!(
            unsafe { fixed.try_put_from_ptr(&step as *const u8) },
            TryPut::Full
        );
        let mut out = 0u8;
        assert_eq!(
            unsafe { fixed.try_get_into_ptr(&mut out as *mut u8) },
            TryGetFixedInto::Loaded(1)
        );
        assert_eq!(out, step);
    }
}

#[test]
fn shared_ring_zero_length_payloads_and_empty_batches() {
    let ring = SharedRing::create(4, 8).expect("shared ring");
    let empty: &[u8] = &[];
    let sentinel_buf = [0x41u8; 3];
    let end_ptr = unsafe { sentinel_buf.as_ptr().add(sentinel_buf.len()) };

    // Single put/get with dangling empty slice and end-of-allocation pointer.
    assert_eq!(
        unsafe { ring.try_put_from_ptr(empty.as_ptr(), 0) },
        TryPut::Stored
    );
    let empty_mut: &mut [u8] = &mut [];
    assert_eq!(
        unsafe { ring.try_get_into_ptr(empty_mut.as_mut_ptr(), 0, false) },
        TryGetInto::Loaded(0)
    );

    assert_eq!(unsafe { ring.try_put_from_ptr(end_ptr, 0) }, TryPut::Stored);
    let mut dst_canary = [0xCCu8; 8];
    assert_eq!(
        unsafe { ring.try_get_into_ptr(dst_canary.as_mut_ptr(), dst_canary.len(), false) },
        TryGetInto::Loaded(0)
    );
    assert_eq!(dst_canary, [0xCCu8; 8]);

    // Single claim_get + raw claim_get on 0-byte payload.
    assert_eq!(
        unsafe { ring.try_put_from_ptr(empty.as_ptr(), 0) },
        TryPut::Stored
    );
    match ring.try_claim_get(false) {
        TryGetClaim::Loaded(mut msg) => {
            assert_eq!(msg.as_slice(), b"");
            assert!(!msg.as_ptr().is_null());
            msg.release();
        }
        _ => panic!("expected claimed 0-byte message"),
    }
    assert_eq!(
        unsafe { ring.try_put_from_ptr(empty.as_ptr(), 0) },
        TryPut::Stored
    );
    let raw_mpmc = ring
        .try_claim_get_raw(false)
        .expect("raw mpmc 0-byte claim");
    assert_eq!(raw_mpmc.len, 0);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(raw_mpmc.ptr_addr as *const u8, raw_mpmc.len) },
        b""
    );
    unsafe { ring.release_get_raw(raw_mpmc.slot_addr, raw_mpmc.pos) };

    // Advance cursor from 4 to 7 (slot index 3) so the next batch of 3 wraps across slots [3, 0, 1].
    for _ in 0..3 {
        assert_eq!(
            unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0, 1, true) },
            TryPutMany::Stored(1)
        );
        let step_claim = ring
            .try_claim_get_raw(false)
            .expect("advance cursor 0-byte claim");
        assert_eq!(step_claim.len, 0);
        unsafe { ring.release_get_raw(step_claim.slot_addr, step_claim.pos) };
    }

    // Ring cursor is now at 7 (slot index 3): a batch of 3 wraps across slots [3, 0, 1].
    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0, 0, true) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0, 3, true) },
        TryPutMany::Stored(3)
    );
    assert_eq!(
        unsafe { ring.try_get_batch_into_ptr(empty_mut.as_mut_ptr(), 0, None, true, false, 0) },
        TryGetMany::Loaded(0)
    );
    let mut lens = [99u64; 3];
    assert_eq!(
        unsafe {
            ring.try_get_batch_into_ptr(
                empty_mut.as_mut_ptr(),
                0,
                Some(lens.as_mut_ptr()),
                true,
                false,
                3,
            )
        },
        TryGetMany::Loaded(3)
    );
    assert_eq!(lens, [0, 0, 0]);

    // try_put_many_from_slices with empty list and mixed 0/non-zero payloads across wraparound.
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&[], true) },
        TryPutMany::Stored(0)
    );
    let msg_a = b"abc";
    let msg_b = b"xy";
    let slices = [
        (empty.as_ptr() as usize, 0usize),
        (msg_a.as_ptr() as usize, msg_a.len()),
        (end_ptr as usize, 0usize),
        (msg_b.as_ptr() as usize, msg_b.len()),
    ];
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&slices, true) },
        TryPutMany::Stored(4)
    );
    match ring.try_get_many_claim(0, false) {
        TryGetManyClaim::Loaded(zero_claims) => assert_eq!(zero_claims.len(), 0),
        _ => panic!("expected empty Loaded claim for max_messages=0"),
    }
    match ring.try_get_many_claim(4, false) {
        TryGetManyClaim::Loaded(claims) => {
            assert_eq!(claims.len(), 4);
            assert_eq!(claims.as_slice(0), b"");
            assert_eq!(claims.as_slice(1), b"abc");
            assert_eq!(claims.as_slice(2), b"");
            assert_eq!(claims.as_slice(3), b"xy");
        }
        _ => panic!("expected 4 claimed messages"),
    }

    // try_put_many_repeated_from_ptr with 0-byte payload and canary-guarded target_stride == slot_size.
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0, 0, true) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0, 4, true) },
        TryPutMany::Stored(4)
    );
    let mut batch_canary = [0xCCu8; 32];
    let mut lens4 = [77u64; 4];
    assert_eq!(
        unsafe {
            ring.try_get_batch_into_ptr(
                batch_canary.as_mut_ptr(),
                8,
                Some(lens4.as_mut_ptr()),
                true,
                false,
                4,
            )
        },
        TryGetMany::Loaded(4)
    );
    assert_eq!(lens4, [0, 0, 0, 0]);
    assert!(batch_canary.iter().all(|&b| b == 0xCC));

    // Fixed SharedRing zero-count batch ops.
    let fixed = SharedRing::create_fixed(4, 8).expect("fixed shared ring");
    assert_eq!(
        unsafe { fixed.try_put_batch_from_ptr(empty.as_ptr(), 8, 0, false) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { fixed.try_put_many_from_slices(&[], false) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { fixed.try_put_many_repeated_from_ptr(empty.as_ptr(), 8, 0, false) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { fixed.try_get_batch_into_ptr(empty_mut.as_mut_ptr(), 8, None, false, true, 0) },
        TryGetMany::Loaded(0)
    );
    match fixed.try_get_many_claim(0, true) {
        TryGetManyClaim::Loaded(c) => assert_eq!(c.len(), 0),
        _ => panic!("expected empty fixed claim"),
    }

    // Closed empty batch puts must report Closed; max_messages=0 gets report Loaded(0).
    ring.close();
    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0, 0, true) },
        TryPutMany::Closed
    );
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&[], true) },
        TryPutMany::Closed
    );
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0, 0, true) },
        TryPutMany::Closed
    );
    assert_eq!(
        unsafe { ring.try_get_batch_into_ptr(empty_mut.as_mut_ptr(), 0, None, true, false, 0) },
        TryGetMany::Loaded(0)
    );
}

#[test]
fn spsc_ring_zero_length_payloads_claims_and_batches() {
    let ring = SpscRing::create(4, 8).expect("spsc ring");
    let empty: &[u8] = &[];
    let empty_mut: &mut [u8] = &mut [];

    assert_eq!(
        unsafe { ring.try_put_from_ptr(empty.as_ptr(), 0) },
        TryPut::Stored
    );
    assert_eq!(
        unsafe { ring.try_get_into_ptr(empty_mut.as_mut_ptr(), 0) },
        TryGetInto::Loaded(0)
    );

    // Abort try_claim_put without publish, then publish 0-byte payload.
    {
        let mut slot = match ring.try_claim_put() {
            SpscTryPutClaim::Claimed(slot) => slot,
            _ => panic!("expected spsc claim"),
        };
        slot.as_mut_slice()[..4].copy_from_slice(b"junk");
    }
    assert_eq!(ring.qsize(), 0);

    {
        let mut slot = match ring.try_claim_put() {
            SpscTryPutClaim::Claimed(slot) => slot,
            _ => panic!("expected spsc claim"),
        };
        slot.publish(0);
    }
    match ring.try_claim_get() {
        SpscTryGetClaim::Loaded(mut msg) => {
            assert_eq!(msg.as_slice(), b"");
            assert!(!msg.as_ptr().is_null());
            msg.release();
        }
        _ => panic!("expected 0-byte claim"),
    }

    // Raw SPSC claim_put/claim_get with 0-byte length.
    let (idx, pos, ptr_addr, slot_sz) = ring.try_claim_put_raw().expect("raw claim put");
    assert_eq!(slot_sz, 8);
    assert_ne!(ptr_addr, 0);
    unsafe { ring.publish_put_raw(idx, pos, 0) };
    let (gpos, gptr, glen) = ring.try_claim_get_raw().expect("raw claim get");
    assert_eq!(glen, 0);
    let raw_slice = unsafe { std::slice::from_raw_parts(gptr as *const u8, glen) };
    assert_eq!(raw_slice, b"");
    unsafe { ring.release_get_raw(gpos) };

    // Cursor is at 3 -> batch of 3 wraps across [3, 0, 1].
    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0, 0) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0, 3) },
        TryPutMany::Stored(3)
    );
    // Fast packed-stride path with target_stride=0.
    let mut lens3 = [88u64; 3];
    assert_eq!(
        unsafe {
            ring.try_get_batch_into_ptr(
                empty_mut.as_mut_ptr(),
                0,
                Some(lens3.as_mut_ptr()),
                true,
                3,
            )
        },
        TryGetMany::Loaded(3)
    );
    assert_eq!(lens3, [0, 0, 0]);

    // try_put_many_from_slices with empty and mixed zero/non-zero lengths across wraparound.
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&[]) },
        TryPutMany::Stored(0)
    );
    let payload = b"hello";
    let slices = [
        (empty.as_ptr() as usize, 0usize),
        (b"hi".as_ptr() as usize, 2usize),
        (empty.as_ptr() as usize, 0usize),
        (payload.as_ptr() as usize, payload.len()),
    ];
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&slices) },
        TryPutMany::Stored(4)
    );
    match ring.try_claim_get_many(0) {
        SpscTryGetManyClaim::Loaded(zero) => assert_eq!(zero.len(), 0),
        _ => panic!("expected empty Loaded claim"),
    }
    match ring.try_claim_get_many(4) {
        SpscTryGetManyClaim::Loaded(msgs) => {
            assert_eq!(msgs.len(), 4);
            assert_eq!(msgs.as_slice(0), b"");
            assert_eq!(msgs.as_slice(1), b"hi");
            assert_eq!(msgs.as_slice(2), b"");
            assert_eq!(msgs.as_slice(3), b"hello");
        }
        _ => panic!("expected 4 spsc claimed messages"),
    }

    // Repeated 0-byte put + canary-guarded get_batch with target_stride=8.
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0, 0) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0, 4) },
        TryPutMany::Stored(4)
    );
    let mut dst_canary = [0xDDu8; 32];
    let mut lens4 = [55u64; 4];
    assert_eq!(
        unsafe {
            ring.try_get_batch_into_ptr(
                dst_canary.as_mut_ptr(),
                8,
                Some(lens4.as_mut_ptr()),
                true,
                4,
            )
        },
        TryGetMany::Loaded(4)
    );
    assert_eq!(lens4, [0, 0, 0, 0]);
    assert!(dst_canary.iter().all(|&b| b == 0xDD));

    ring.close();
    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0, 0) },
        TryPutMany::Closed
    );
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&[]) },
        TryPutMany::Closed
    );
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0, 0) },
        TryPutMany::Closed
    );
}

#[test]
fn fixed_spsc_ring_empty_batches_and_claims() {
    let ring = FixedSpscRing::create(4, 8).expect("fixed spsc ring");
    let empty: &[u8] = &[];
    let empty_mut: &mut [u8] = &mut [];
    let empty_u64: &mut [u64] = &mut [];

    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&[]) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0) },
        TryPutMany::Stored(0)
    );
    assert_eq!(
        unsafe {
            ring.try_get_batch_into_ptr(empty_mut.as_mut_ptr(), Some(empty_u64.as_mut_ptr()), 0)
        },
        TryGetManyFixedInto::Loaded(0)
    );
    match ring.try_claim_get_many(0) {
        FixedSpscTryGetManyClaim::Loaded(recs) => assert_eq!(recs.len(), 0),
        _ => panic!("expected empty FixedSpsc claim"),
    }

    // Abort claim_put, then publish and claim_get across wraparound.
    for round in 0..6u8 {
        {
            let mut aborted = match ring.try_claim_put() {
                FixedSpscTryPutClaim::Claimed(slot) => slot,
                _ => panic!("expected fixed spsc claim"),
            };
            aborted.as_mut_slice().fill(0xEE);
        }
        assert_eq!(ring.qsize(), 0);

        {
            let mut slot = match ring.try_claim_put() {
                FixedSpscTryPutClaim::Claimed(slot) => slot,
                _ => panic!("expected fixed spsc claim"),
            };
            let slice = slot.as_mut_slice();
            assert_eq!(slice.len(), 8);
            slice.fill(round);
            slot.publish();
        }

        match ring.try_claim_get() {
            FixedSpscTryGetClaim::Loaded(mut rec) => {
                assert_eq!(rec.as_slice(), &[round; 8]);
                rec.release();
            }
            _ => panic!("expected fixed spsc claimed record"),
        }
    }

    // Raw claim_put / claim_get on FixedSpscRing.
    let (ppos, pptr, rsize) = ring.try_claim_put_raw().expect("fixed raw put");
    assert_eq!(rsize, 8);
    unsafe {
        std::slice::from_raw_parts_mut(pptr as *mut u8, rsize).copy_from_slice(b"rawfixed");
        ring.publish_put_raw(ppos);
    }
    let (gpos, gptr, grsize) = ring.try_claim_get_raw().expect("fixed raw get");
    assert_eq!(grsize, 8);
    assert_eq!(
        unsafe { std::slice::from_raw_parts(gptr as *const u8, grsize) },
        b"rawfixed"
    );
    unsafe { ring.release_get_raw(gpos) };

    ring.close();
    assert_eq!(
        unsafe { ring.try_put_batch_from_ptr(empty.as_ptr(), 0) },
        TryPutMany::Closed
    );
    assert_eq!(
        unsafe { ring.try_put_many_from_slices(&[]) },
        TryPutMany::Closed
    );
    assert_eq!(
        unsafe { ring.try_put_many_repeated_from_ptr(empty.as_ptr(), 0) },
        TryPutMany::Closed
    );
}

#[test]
fn fill_fixed_u64_lengths_handles_all_alignments_odd_sizes_and_edge_counts() {
    // Count=0 edge cases: unaligned non-multiple-of-8 3-byte array, dangling slice, one-past-end.
    let mut tiny = [0x5Au8; 3];
    let unaligned_tiny_ptr = unsafe { tiny.as_mut_ptr().add(1) as *mut u64 };
    unsafe { fill_fixed_u64_lengths(unaligned_tiny_ptr, 0, 0xDEAD_BEEF) };
    assert_eq!(tiny, [0x5A; 3]);

    let empty_u64: &mut [u64] = &mut [];
    unsafe { fill_fixed_u64_lengths(empty_u64.as_mut_ptr(), 0, 0xCAFE_BABE) };
    let one_past_end = unsafe { tiny.as_mut_ptr().add(tiny.len()) as *mut u64 };
    unsafe { fill_fixed_u64_lengths(one_past_end, 0, 0x1234_5678) };
    assert_eq!(tiny, [0x5A; 3]);

    for count in [0usize, 1, 2, 3, 5, 7, 8, 9, 15, 16, 17, 23] {
        let value = 0x0102_0304_0506_0708u64 + count as u64;
        for align_rem in 0..8usize {
            let ((), decoded) = run_with_unaligned_u64_out(count, align_rem, 0xA5, |ptr| unsafe {
                fill_fixed_u64_lengths(ptr, count, value);
            });
            assert_eq!(decoded, vec![value; count]);
        }
    }
}

#[test]
fn batch_get_writes_unaligned_u64_lengths_across_all_rings() {
    for count in [1usize, 3, 17] {
        // Capacity=20 (non-power-of-two, >=17) and advance cursor to 15 so 17-item batches wrap.
        let cap = 20;
        let slot_sz = 5;

        // 1) SharedRing variable-length path (write_unaligned) and equal-slot fast path (fill_fixed_u64_lengths).
        let shared = SharedRing::create(cap, slot_sz).expect("shared ring");
        for _ in 0..15 {
            assert_eq!(
                unsafe { shared.try_put_from_ptr(b"pad".as_ptr(), 3) },
                TryPut::Stored
            );
            let mut tmp = [0u8; 5];
            assert_eq!(
                unsafe { shared.try_get_into_ptr(tmp.as_mut_ptr(), tmp.len(), false) },
                TryGetInto::Loaded(3)
            );
        }

        // Variable lengths across wraparound.
        let mut expected_lens = Vec::with_capacity(count);
        for i in 0..count {
            let len = (i % slot_sz) + 1;
            let payload = vec![(i as u8).wrapping_add(1); len];
            assert_eq!(
                unsafe { shared.try_put_from_ptr(payload.as_ptr(), len) },
                TryPut::Stored
            );
            expected_lens.push(len as u64);
        }
        let mut out = vec![0xBBu8; count * slot_sz];
        let (res, decoded) =
            run_with_unaligned_u64_out(count, (count % 7).max(1), 0x7E, |lptr| unsafe {
                shared.try_get_batch_into_ptr(
                    out.as_mut_ptr(),
                    slot_sz,
                    Some(lptr),
                    true,
                    false,
                    count,
                )
            });
        assert_eq!(res, TryGetMany::Loaded(count));
        assert_eq!(decoded, expected_lens);
        for (i, &len) in expected_lens.iter().enumerate() {
            let row = &out[i * slot_sz..(i + 1) * slot_sz];
            let l = len as usize;
            assert!(row[..l].iter().all(|&b| b == (i as u8).wrapping_add(1)));
            assert!(row[l..].iter().all(|&b| b == 0xBB));
        }

        // Full-slot equal-length fast path on SharedRing (hits fill_fixed_u64_lengths).
        let full_batch: Vec<u8> = (0..count)
            .flat_map(|i| std::iter::repeat_n((i as u8).wrapping_add(0x10), slot_sz))
            .collect();
        assert_eq!(
            unsafe { shared.try_put_batch_from_ptr(full_batch.as_ptr(), slot_sz, count, true) },
            TryPutMany::Stored(count)
        );
        let mut full_out = vec![0u8; count * slot_sz];
        let (res, decoded) =
            run_with_unaligned_u64_out(count, ((count + 2) % 7).max(1), 0x3C, |lptr| unsafe {
                shared.try_get_batch_into_ptr(
                    full_out.as_mut_ptr(),
                    slot_sz,
                    Some(lptr),
                    true,
                    false,
                    count,
                )
            });
        assert_eq!(res, TryGetMany::Loaded(count));
        assert_eq!(decoded, vec![slot_sz as u64; count]);
        assert_eq!(full_out, full_batch);

        // 2) SharedRing fixed mode (hits fill_fixed_u64_lengths).
        let shared_fixed = SharedRing::create_fixed(cap, slot_sz).expect("shared fixed");
        assert_eq!(
            unsafe {
                shared_fixed.try_put_batch_from_ptr(full_batch.as_ptr(), slot_sz, count, false)
            },
            TryPutMany::Stored(count)
        );
        let mut fixed_out = vec![0u8; count * slot_sz];
        let (res, decoded) = run_with_unaligned_u64_out(count, 3, 0x91, |lptr| unsafe {
            shared_fixed.try_get_batch_into_ptr(
                fixed_out.as_mut_ptr(),
                slot_sz,
                Some(lptr),
                false,
                true,
                count,
            )
        });
        assert_eq!(res, TryGetMany::Loaded(count));
        assert_eq!(decoded, vec![slot_sz as u64; count]);
        assert_eq!(fixed_out, full_batch);

        // 3) SpscRing: equal-slot fast path, packed-stride fast path, and variable-length path.
        let spsc = SpscRing::create(cap, slot_sz).expect("spsc ring");
        for _ in 0..15 {
            assert_eq!(
                unsafe { spsc.try_put_from_ptr(b"p".as_ptr(), 1) },
                TryPut::Stored
            );
            let mut tmp = [0u8; 5];
            assert_eq!(
                unsafe { spsc.try_get_into_ptr(tmp.as_mut_ptr(), tmp.len()) },
                TryGetInto::Loaded(1)
            );
        }
        // Full-slot fast path.
        assert_eq!(
            unsafe { spsc.try_put_batch_from_ptr(full_batch.as_ptr(), slot_sz, count) },
            TryPutMany::Stored(count)
        );
        let mut spsc_out = vec![0u8; count * slot_sz];
        let (res, decoded) = run_with_unaligned_u64_out(count, 1, 0x4D, |lptr| unsafe {
            spsc.try_get_batch_into_ptr(spsc_out.as_mut_ptr(), slot_sz, Some(lptr), true, count)
        });
        assert_eq!(res, TryGetMany::Loaded(count));
        assert_eq!(decoded, vec![slot_sz as u64; count]);
        assert_eq!(spsc_out, full_batch);

        // Packed-stride (< slot_sz) fast path.
        let packed_stride = 3usize;
        let packed_in: Vec<u8> = (0..count * packed_stride)
            .map(|i| (i as u8) ^ 0x22)
            .collect();
        assert_eq!(
            unsafe { spsc.try_put_batch_from_ptr(packed_in.as_ptr(), packed_stride, count) },
            TryPutMany::Stored(count)
        );
        let mut packed_out = vec![0u8; count * packed_stride];
        let (res, decoded) = run_with_unaligned_u64_out(count, 5, 0x62, |lptr| unsafe {
            spsc.try_get_batch_into_ptr(
                packed_out.as_mut_ptr(),
                packed_stride,
                Some(lptr),
                true,
                count,
            )
        });
        assert_eq!(res, TryGetMany::Loaded(count));
        assert_eq!(decoded, vec![packed_stride as u64; count]);
        assert_eq!(packed_out, packed_in);

        // Variable-length unaligned write_unaligned path.
        for (i, &len) in expected_lens.iter().enumerate() {
            let payload = vec![(i as u8).wrapping_add(0x40); len as usize];
            assert_eq!(
                unsafe { spsc.try_put_from_ptr(payload.as_ptr(), payload.len()) },
                TryPut::Stored
            );
        }
        let mut var_out = vec![0xE1u8; count * slot_sz];
        let (res, decoded) = run_with_unaligned_u64_out(count, 7, 0x8F, |lptr| unsafe {
            spsc.try_get_batch_into_ptr(var_out.as_mut_ptr(), slot_sz, Some(lptr), true, count)
        });
        assert_eq!(res, TryGetMany::Loaded(count));
        assert_eq!(decoded, expected_lens);
        for (i, &len) in expected_lens.iter().enumerate() {
            let row = &var_out[i * slot_sz..(i + 1) * slot_sz];
            let l = len as usize;
            assert!(row[..l].iter().all(|&b| b == (i as u8).wrapping_add(0x40)));
            assert!(row[l..].iter().all(|&b| b == 0xE1));
        }

        // 4) FixedSpscRing unaligned lengths output across wraparound.
        let fixed_spsc = FixedSpscRing::create(cap, slot_sz).expect("fixed spsc");
        for _ in 0..15 {
            assert_eq!(
                unsafe { fixed_spsc.try_put_from_ptr(b"12345".as_ptr()) },
                TryPut::Stored
            );
            let mut tmp = [0u8; 5];
            assert_eq!(
                unsafe { fixed_spsc.try_get_into_ptr(tmp.as_mut_ptr()) },
                TryGetFixedInto::Loaded(5)
            );
        }
        assert_eq!(
            unsafe { fixed_spsc.try_put_batch_from_ptr(full_batch.as_ptr(), count) },
            TryPutMany::Stored(count)
        );
        let mut fs_out = vec![0u8; count * slot_sz];
        let (res, decoded) = run_with_unaligned_u64_out(count, 2, 0x19, |lptr| unsafe {
            fixed_spsc.try_get_batch_into_ptr(fs_out.as_mut_ptr(), Some(lptr), count)
        });
        assert_eq!(res, TryGetManyFixedInto::Loaded(count));
        assert_eq!(decoded, vec![slot_sz as u64; count]);
        assert_eq!(fs_out, full_batch);
    }
}

#[test]
fn wraparound_payload_canaries_and_metadata_isolation() {
    // Direct test of raw ring copy helpers with prefix & suffix canaries and wraparound.
    for &(cap, slot_sz, index, count) in &[
        (5usize, 7usize, 3usize, 4usize),
        (4, 16, 2, 4),
        (4, 8, 1, 0),
    ] {
        let prefix = 5usize;
        let suffix = 7usize;
        let mut ring_buf = vec![0xA9u8; prefix + cap * slot_sz + suffix];
        let payload_base = unsafe { ring_buf.as_mut_ptr().add(prefix) };

        let src: Vec<u8> = (0..count * slot_sz)
            .map(|i| (i as u8).wrapping_add(1))
            .collect();
        unsafe {
            copy_slots_into_ring(
                payload_base,
                slot_sz,
                cap,
                index,
                src.as_ptr(),
                count,
                false,
            );
        }
        assert!(ring_buf[..prefix].iter().all(|&b| b == 0xA9));
        assert!(ring_buf[prefix + cap * slot_sz..]
            .iter()
            .all(|&b| b == 0xA9));

        let mut dst_buf = vec![0xB7u8; 3 + count * slot_sz + 5];
        unsafe {
            copy_slots_from_ring(
                payload_base,
                slot_sz,
                cap,
                index,
                dst_buf.as_mut_ptr().add(3),
                count,
                false,
            );
        }
        assert!(dst_buf[..3].iter().all(|&b| b == 0xB7));
        assert_eq!(&dst_buf[3..3 + count * slot_sz], src.as_slice());
        assert!(dst_buf[3 + count * slot_sz..].iter().all(|&b| b == 0xB7));

        let rep = vec![0x5Eu8; slot_sz];
        unsafe {
            copy_repeated_into_ring(
                payload_base,
                slot_sz,
                cap,
                index,
                rep.as_ptr(),
                count,
                false,
            );
        }
        assert!(ring_buf[..prefix].iter().all(|&b| b == 0xA9));
        assert!(ring_buf[prefix + cap * slot_sz..]
            .iter()
            .all(|&b| b == 0xA9));
        let mut rep_out = vec![0u8; count * slot_sz];
        unsafe {
            copy_slots_from_ring(
                payload_base,
                slot_sz,
                cap,
                index,
                rep_out.as_mut_ptr(),
                count,
                false,
            );
        }
        assert!(rep_out.iter().all(|&b| b == 0x5E));
    }

    // SpscRing with non-power-of-two capacity=5 and odd slot_size=7: plant canaries in the
    // alignment gap between `lengths` and `payload` and verify wraparound writes stay isolated.
    let spsc_layout = SpscLayout::new(5, 7).expect("spsc layout");
    let spsc = SpscRing::create(5, 7).expect("spsc");
    let (spsc_name, _, _) = spsc.descriptor();
    let spsc_insp = SharedMemory::open_ring(
        spsc_name,
        spsc_layout.total_len,
        spsc_layout.payload_offset,
        spsc_layout.mirror_len,
    )
    .expect("spsc inspector");
    let gap_start = spsc_layout.lengths_offset + spsc_layout.capacity * size_of::<u32>();
    assert!(gap_start < spsc_layout.payload_offset);
    unsafe {
        for off in gap_start..spsc_layout.payload_offset {
            spsc_insp.base_ptr().add(off).write(0x5D);
        }
    }

    // Fill slots with 0xEE canary bytes, drain, wrap around, and write shorter messages via
    // put / claim_put / raw claim_put so stale 0xEE tail bytes never leak into consumer buffers.
    for _ in 0..5 {
        assert_eq!(
            unsafe { spsc.try_put_from_ptr([0xEEu8; 7].as_ptr(), 7) },
            TryPut::Stored
        );
    }
    for _ in 0..5 {
        let mut out = [0u8; 7];
        assert_eq!(
            unsafe { spsc.try_get_into_ptr(out.as_mut_ptr(), 7) },
            TryGetInto::Loaded(7)
        );
        assert_eq!(out, [0xEEu8; 7]);
    }
    for step in 0..7u8 {
        let msg = [step + 1, step + 2];
        match step % 3 {
            0 => assert_eq!(
                unsafe { spsc.try_put_from_ptr(msg.as_ptr(), msg.len()) },
                TryPut::Stored
            ),
            1 => {
                let mut slot = match spsc.try_claim_put() {
                    SpscTryPutClaim::Claimed(s) => s,
                    _ => panic!("expected claim"),
                };
                slot.as_mut_slice()[..msg.len()].copy_from_slice(&msg);
                slot.publish(msg.len());
            }
            _ => {
                let (idx, pos, ptr_addr, sz) = spsc.try_claim_put_raw().expect("raw put");
                assert_eq!(sz, 7);
                unsafe {
                    std::slice::from_raw_parts_mut(ptr_addr as *mut u8, sz)[..msg.len()]
                        .copy_from_slice(&msg);
                    spsc.publish_put_raw(idx, pos, msg.len());
                }
            }
        }
        let mut dst_buf = [0xAAu8; 11];
        let res = unsafe { spsc.try_get_into_ptr(dst_buf.as_mut_ptr().add(2), 7) };
        assert_eq!(res, TryGetInto::Loaded(2));
        assert_eq!(&dst_buf[..2], &[0xAA, 0xAA]);
        assert_eq!(&dst_buf[2..4], &msg);
        assert!(dst_buf[4..].iter().all(|&b| b == 0xAA));
    }

    check_header_padding_zero(spsc.header());
    unsafe {
        for off in gap_start..spsc_layout.payload_offset {
            assert_eq!(
                spsc_insp.base_ptr().add(off).read(),
                0x5D,
                "SpscLayout gap byte at {off} clobbered"
            );
        }
    }

    // Exercise SpscRing packed-stride copy paths for both specialized strides (8, 16) and fallback
    // strides (7, 13) with intentionally unaligned (+1) source & destination buffers across wraparound.
    for &(slot_sz, stride) in &[(16usize, 8usize), (20, 16), (13, 7), (17, 13)] {
        let ring = SpscRing::create(4, slot_sz).expect("packed spsc");
        // Advance cursor to slot 3.
        for _ in 0..3 {
            assert_eq!(
                unsafe { ring.try_put_from_ptr(b"x".as_ptr(), 1) },
                TryPut::Stored
            );
            let mut tmp = [0u8; 32];
            assert_eq!(
                unsafe { ring.try_get_into_ptr(tmp.as_mut_ptr(), tmp.len()) },
                TryGetInto::Loaded(1)
            );
        }
        let count = 3usize;
        let mut src_guarded = vec![0xC1u8; 1 + count * stride + 3];
        for i in 0..count * stride {
            src_guarded[1 + i] = (i as u8).wrapping_mul(3).wrapping_add(1);
        }
        assert_eq!(
            unsafe { ring.try_put_batch_from_ptr(src_guarded.as_ptr().add(1), stride, count) },
            TryPutMany::Stored(count)
        );
        let mut dst_guarded = vec![0xD2u8; 1 + count * stride + 3];
        assert_eq!(
            unsafe {
                ring.try_get_batch_into_ptr(
                    dst_guarded.as_mut_ptr().add(1),
                    stride,
                    None,
                    true,
                    count,
                )
            },
            TryGetMany::Loaded(count)
        );
        assert_eq!(dst_guarded[0], 0xD2);
        assert_eq!(
            &dst_guarded[1..1 + count * stride],
            &src_guarded[1..1 + count * stride]
        );
        assert!(dst_guarded[1 + count * stride..].iter().all(|&b| b == 0xD2));
    }

    // SharedRing non-power-of-two (cap=5, slot_size=7): verify SlotMeta::reserved & Header pads untouched.
    let mpmc_layout = Layout::new(5, 7).expect("mpmc layout");
    let mpmc = SharedRing::create(5, 7).expect("mpmc");
    let (mpmc_name, _, _) = mpmc.descriptor();
    let mpmc_insp = SharedMemory::open_ring(
        mpmc_name,
        mpmc_layout.total_len,
        mpmc_layout.payload_offset,
        mpmc_layout.mirror_len,
    )
    .expect("mpmc inspector");

    for round in 0..9u8 {
        let data = [round; 7];
        assert_eq!(
            unsafe { mpmc.try_put_from_ptr(data.as_ptr(), 7) },
            TryPut::Stored
        );
        let mut out = [0x6Bu8; 9];
        assert_eq!(
            unsafe { mpmc.try_get_into_ptr(out.as_mut_ptr().add(1), 7, false) },
            TryGetInto::Loaded(7)
        );
        assert_eq!(out[0], 0x6B);
        assert_eq!(&out[1..8], &data);
        assert_eq!(out[8], 0x6B);
    }
    check_header_padding_zero(mpmc.header());
    unsafe {
        for idx in 0..mpmc_layout.capacity {
            let slot_p: *const SlotMeta = slot_meta_ptr(mpmc_insp.base_ptr(), &mpmc_layout, idx);
            let reserved = addr_of!((*slot_p).reserved).read();
            assert!(
                reserved.iter().all(|&b| b == 0),
                "SlotMeta[{idx}].reserved clobbered"
            );
        }
    }

    // FixedSpscRing non-power-of-two (cap=5, record_size=7) wraparound + Header pads untouched.
    let fs_layout = FixedLayout::new(5, 7).expect("fixed layout");
    assert_eq!(fs_layout.total_len, size_of::<Header>() + 5 * 7);
    let fspsc = FixedSpscRing::create(5, 7).expect("fixed spsc");
    for round in 0..8u8 {
        let rec = [round.wrapping_add(11); 7];
        assert_eq!(
            unsafe { fspsc.try_put_from_ptr(rec.as_ptr()) },
            TryPut::Stored
        );
        let mut out = [0x99u8; 9];
        assert_eq!(
            unsafe { fspsc.try_get_into_ptr(out.as_mut_ptr().add(1)) },
            TryGetFixedInto::Loaded(7)
        );
        assert_eq!(out[0], 0x99);
        assert_eq!(&out[1..8], &rec);
        assert_eq!(out[8], 0x99);
    }
    // Wraparound try_put_many_from_slices and try_put_many_repeated_from_ptr on FixedSpscRing.
    let r1 = [0x31u8; 7];
    let r2 = [0x32u8; 7];
    let r3 = [0x33u8; 7];
    let fs_slices = [
        (r1.as_ptr() as usize, r1.len()),
        (r2.as_ptr() as usize, r2.len()),
        (r3.as_ptr() as usize, r3.len()),
    ];
    assert_eq!(
        unsafe { fspsc.try_put_many_from_slices(&fs_slices) },
        TryPutMany::Stored(3)
    );
    let mut fs_batch_out = [0x7Au8; 1 + 21 + 1];
    assert_eq!(
        unsafe { fspsc.try_get_batch_into_ptr(fs_batch_out.as_mut_ptr().add(1), None, 3) },
        TryGetManyFixedInto::Loaded(3)
    );
    assert_eq!(fs_batch_out[0], 0x7A);
    assert_eq!(&fs_batch_out[1..8], &r1);
    assert_eq!(&fs_batch_out[8..15], &r2);
    assert_eq!(&fs_batch_out[15..22], &r3);
    assert_eq!(fs_batch_out[22], 0x7A);

    let rep_rec = [0x44u8; 7];
    assert_eq!(
        unsafe { fspsc.try_put_many_repeated_from_ptr(rep_rec.as_ptr(), 4) },
        TryPutMany::Stored(4)
    );
    match fspsc.try_claim_get_many(4) {
        FixedSpscTryGetManyClaim::Loaded(recs) => {
            assert_eq!(recs.len(), 4);
            for i in 0..4 {
                assert_eq!(recs.as_slice(i), &rep_rec);
            }
        }
        _ => panic!("expected 4 repeated fixed records"),
    }
    check_header_padding_zero(fspsc.header());
}

#[test]
fn simulated_shm_detached_cleanup_and_error_paths() {
    // Error paths must fail cleanly without leaking SimShm or HashMap state.
    assert!(SharedMemory::create(0).is_err());
    assert!(SharedMemory::open("/fmp_nonexistent_segment", 64).is_err());

    let seg_len = crate::layout::os_page_size();
    let seg = SharedMemory::create(seg_len).expect("create sim shm");
    let seg_name = seg.name().to_string();
    assert!(SharedMemory::open_ring(&seg_name, seg_len * 2, 0, 0).is_err());
    drop(seg);
    assert!(SharedMemory::open(&seg_name, seg_len).is_err());

    // Interleaved multiple segments + detached peer reading after creator unlinks & drops.
    let shared = SharedRing::create(4, 16).expect("shared create");
    let spsc = SpscRing::create(4, 16).expect("spsc create");
    let fixed_spsc = FixedSpscRing::create(4, 8).expect("fixed spsc create");

    let (shared_name, s_cap, s_slot) = shared.descriptor();
    let shared_name = shared_name.to_string();
    let (spsc_name, sp_cap, sp_slot) = spsc.descriptor();
    let spsc_name = spsc_name.to_string();
    let (fs_name, fs_cap, fs_rec) = fixed_spsc.descriptor();
    let fs_name = fs_name.to_string();

    // Header validation mismatches must not leak.
    assert!(SharedRing::open(&spsc_name, sp_cap, sp_slot).is_err());
    assert!(SharedRing::open(&shared_name, s_cap * 2, s_slot).is_err());
    assert!(SharedRing::open(&shared_name, s_cap, s_slot * 2).is_err());
    assert!(SpscRing::open(&shared_name, s_cap, s_slot).is_err());
    assert!(FixedSpscRing::open(&shared_name, s_cap, s_slot).is_err());

    let shared_peer = SharedRing::open(&shared_name, s_cap, s_slot).expect("shared open");
    let spsc_peer = SpscRing::open(&spsc_name, sp_cap, sp_slot).expect("spsc open");
    let fs_peer = FixedSpscRing::open(&fs_name, fs_cap, fs_rec).expect("fixed spsc open");

    assert_eq!(
        unsafe { shared.try_put_from_ptr(b"detached-mpmc".as_ptr(), 13) },
        TryPut::Stored
    );
    assert_eq!(
        unsafe { spsc.try_put_from_ptr(b"detached-spsc".as_ptr(), 13) },
        TryPut::Stored
    );
    assert_eq!(
        unsafe { fixed_spsc.try_put_from_ptr(b"detach08".as_ptr()) },
        TryPut::Stored
    );

    // Close and drop all creators BEFORE detached peers drain; unlinked names disappear from
    // REGISTRY while Arc<SimShm> keeps backing allocations alive until peers drop.
    shared.close();
    spsc.close();
    fixed_spsc.close();
    drop(shared);
    drop(spsc);
    drop(fixed_spsc);

    assert!(SharedRing::open(&shared_name, s_cap, s_slot).is_err());
    assert!(SpscRing::open(&spsc_name, sp_cap, sp_slot).is_err());
    assert!(FixedSpscRing::open(&fs_name, fs_cap, fs_rec).is_err());

    let mut buf = [0u8; 16];
    assert_eq!(
        unsafe { shared_peer.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) },
        TryGetInto::Loaded(13)
    );
    assert_eq!(&buf[..13], b"detached-mpmc");
    assert_eq!(
        unsafe { shared_peer.try_get_into_ptr(buf.as_mut_ptr(), buf.len(), false) },
        TryGetInto::Closed
    );

    assert_eq!(
        unsafe { spsc_peer.try_get_into_ptr(buf.as_mut_ptr(), buf.len()) },
        TryGetInto::Loaded(13)
    );
    assert_eq!(&buf[..13], b"detached-spsc");
    assert_eq!(
        unsafe { spsc_peer.try_get_into_ptr(buf.as_mut_ptr(), buf.len()) },
        TryGetInto::Closed
    );

    let mut fbuf = [0u8; 8];
    assert_eq!(
        unsafe { fs_peer.try_get_into_ptr(fbuf.as_mut_ptr()) },
        TryGetFixedInto::Loaded(8)
    );
    assert_eq!(&fbuf, b"detach08");
    assert_eq!(
        unsafe { fs_peer.try_get_into_ptr(fbuf.as_mut_ptr()) },
        TryGetFixedInto::Closed
    );

    // Also test peer-drops-first ordering with raw SharedMemory::create / open.
    let mut raw_creator = SharedMemory::create(128).expect("raw creator");
    let raw_name = raw_creator.name().to_string();
    unsafe {
        raw_creator.as_mut_slice()[..5].copy_from_slice(b"hello");
    }
    let raw_peer = SharedMemory::open(&raw_name, 128).expect("raw peer");
    unsafe {
        assert_eq!(&raw_peer.as_slice()[..5], b"hello");
    }
    drop(raw_peer);
    drop(raw_creator);
}

#[test]
fn oversize_payload_recheck_and_preservation() {
    reset_writable_prefaults();
    let ring = Arc::new(SharedRing::create(4, 8).expect("shared ring"));
    assert_eq!(writable_prefaults(), 1);
    let (name, cap, slot) = ring.descriptor();
    reset_writable_prefaults();
    let peer = SharedRing::open(name, cap, slot).expect("peer open");
    assert_eq!(writable_prefaults(), 0);
    drop(peer);

    // Put valid prefix, oversized payload (8 > stride 4), and trailing valid message.
    for msg in [b"ok".as_slice(), b"oversize", b"xy"] {
        assert_eq!(
            unsafe { ring.try_put_from_ptr(msg.as_ptr(), msg.len()) },
            TryPut::Stored
        );
    }

    let mut out = [0xAAu8; 12];
    let mut lens = [0u64; 3];
    assert_eq!(
        unsafe {
            ring.try_get_batch_into_ptr(
                out.as_mut_ptr(),
                4,
                Some(lens.as_mut_ptr()),
                true,
                false,
                3,
            )
        },
        TryGetMany::Loaded(1)
    );
    assert_eq!(&out[..2], b"ok");
    assert_eq!(lens[0], 2);

    // Oversized head is preserved without consuming.
    assert_eq!(
        unsafe {
            ring.try_get_batch_into_ptr(
                out.as_mut_ptr(),
                4,
                Some(lens.as_mut_ptr()),
                true,
                false,
                3,
            )
        },
        TryGetMany::PayloadTooLarge(8)
    );
    let mut small = [0xBBu8; 4];
    assert_eq!(
        unsafe { ring.try_get_into_ptr(small.as_mut_ptr(), small.len(), false) },
        TryGetInto::PayloadTooLarge(8)
    );
    assert_eq!(small, [0xBBu8; 4]);

    // Competing consumer drains oversized head during recheck hook -> first consumer sees "xy".
    let competing = Arc::clone(&ring);
    set_oversize_recheck(move || {
        let TryGetClaim::Loaded(claimed) = competing.try_claim_get(false) else {
            panic!("competing consumer must claim oversized head");
        };
        assert_eq!(claimed.as_slice(), b"oversize");
    });
    let mut next = [0u8; 4];
    assert_eq!(
        unsafe { ring.try_get_batch_into_ptr(next.as_mut_ptr(), 4, None, true, false, 2) },
        TryGetMany::Loaded(1)
    );
    clear_oversize_recheck();
    assert_eq!(&next[..2], b"xy");

    // SpscRing oversize check_stride=true preservation and check_stride=false truncation.
    let spsc = SpscRing::create(4, 8).expect("spsc ring");
    for msg in [b"a".as_slice(), b"12345678", b"trunc888"] {
        assert_eq!(
            unsafe { spsc.try_put_from_ptr(msg.as_ptr(), msg.len()) },
            TryPut::Stored
        );
    }
    let mut spsc_out = [0x55u8; 8];
    let mut spsc_lens = [0u64; 2];
    assert_eq!(
        unsafe {
            spsc.try_get_batch_into_ptr(
                spsc_out.as_mut_ptr(),
                4,
                Some(spsc_lens.as_mut_ptr()),
                true,
                2,
            )
        },
        TryGetMany::Loaded(1)
    );
    assert_eq!(spsc_out[0], b'a');
    assert_eq!(spsc_lens[0], 1);
    assert_eq!(
        unsafe {
            spsc.try_get_batch_into_ptr(
                spsc_out.as_mut_ptr(),
                4,
                Some(spsc_lens.as_mut_ptr()),
                true,
                2,
            )
        },
        TryGetMany::PayloadTooLarge(8)
    );
    // Unchecked (check_stride=false) truncates payload to stride while reporting actual length.
    let mut trunc_out = [0u8; 8];
    let mut trunc_lens = [0u64; 2];
    assert_eq!(
        unsafe {
            spsc.try_get_batch_into_ptr(
                trunc_out.as_mut_ptr(),
                4,
                Some(trunc_lens.as_mut_ptr()),
                false,
                2,
            )
        },
        TryGetMany::Loaded(2)
    );
    assert_eq!(&trunc_out[..4], b"1234");
    assert_eq!(&trunc_out[4..8], b"trun");
    assert_eq!(trunc_lens, [8, 8]);
}

#[test]
fn miri_mt_shared_ring_2p2c() {
    let ring = SharedRing::create(4, 16).expect("shared ring");
    let (name, cap, slot_sz) = ring.descriptor();
    let expected_zeros_per_producer = (0..ITERS).filter(|s| s % 5 == 0).count();

    let mut prod_handles = Vec::new();
    for pid in 0..2usize {
        let p_ring = SharedRing::open(name, cap, slot_sz).expect("producer open");
        prod_handles.push(thread::spawn(move || {
            let mut seq = 0usize;
            while seq < ITERS {
                if seq.is_multiple_of(5) {
                    let empty: &[u8] = &[];
                    loop {
                        match unsafe { p_ring.try_put_from_ptr(empty.as_ptr(), 0) } {
                            TryPut::Stored => break,
                            TryPut::Full => thread::yield_now(),
                            TryPut::Closed => panic!("unexpected close"),
                        }
                    }
                    seq += 1;
                } else if seq + 1 < ITERS && !(seq + 1).is_multiple_of(5) && seq % 4 == 1 {
                    let len_a = 5 + (seq % 12);
                    let len_b = 5 + ((seq + 1) % 12);
                    let mut a = vec![0u8; len_a];
                    let mut b = vec![0u8; len_b];
                    fill_tagged_payload(&mut a, pid, seq);
                    fill_tagged_payload(&mut b, pid, seq + 1);
                    let slices = [
                        (a.as_ptr() as usize, a.len()),
                        (b.as_ptr() as usize, b.len()),
                    ];
                    let mut sent = 0usize;
                    while sent < 2 {
                        match unsafe { p_ring.try_put_many_from_slices(&slices[sent..], true) } {
                            TryPutMany::Stored(n) => sent += n,
                            TryPutMany::Full => thread::yield_now(),
                            TryPutMany::Closed => panic!("unexpected close"),
                        }
                    }
                    seq += 2;
                } else {
                    let len = 5 + (seq % 12);
                    let mut buf = vec![0u8; len];
                    fill_tagged_payload(&mut buf, pid, seq);
                    loop {
                        match unsafe { p_ring.try_put_from_ptr(buf.as_ptr(), buf.len()) } {
                            TryPut::Stored => break,
                            TryPut::Full => thread::yield_now(),
                            TryPut::Closed => panic!("unexpected close"),
                        }
                    }
                    seq += 1;
                }
            }
        }));
    }

    let mut cons_handles = Vec::new();
    for cid in 0..2usize {
        let c_ring = SharedRing::open(name, cap, slot_sz).expect("consumer open");
        cons_handles.push(thread::spawn(move || {
            let mut local_seen = Vec::new();
            let mut local_zeros = 0usize;
            let mut scratch = [0u8; 16];
            let mut batch_buf = [0u8; 32];
            let mut batch_lens = [0u64; 2];
            let mut step = cid;
            loop {
                step = step.wrapping_add(1);
                match step % 3 {
                    0 => {
                        match unsafe { c_ring.try_get_into_ptr(scratch.as_mut_ptr(), 16, false) } {
                            TryGetInto::Loaded(0) => local_zeros += 1,
                            TryGetInto::Loaded(n) => {
                                local_seen.push(verify_tagged_payload(&scratch[..n]));
                            }
                            TryGetInto::Empty => thread::yield_now(),
                            TryGetInto::Closed => break,
                            TryGetInto::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                        }
                    }
                    1 => match c_ring.try_claim_get(false) {
                        TryGetClaim::Loaded(msg) => {
                            let s = msg.as_slice();
                            if s.is_empty() {
                                local_zeros += 1;
                            } else {
                                local_seen.push(verify_tagged_payload(s));
                            }
                        }
                        TryGetClaim::Empty => thread::yield_now(),
                        TryGetClaim::Closed => break,
                    },
                    _ => match unsafe {
                        c_ring.try_get_batch_into_ptr(
                            batch_buf.as_mut_ptr(),
                            16,
                            Some(batch_lens.as_mut_ptr()),
                            true,
                            false,
                            2,
                        )
                    } {
                        TryGetMany::Loaded(n) => {
                            for i in 0..n {
                                let len = batch_lens[i] as usize;
                                let row = &batch_buf[i * 16..i * 16 + len];
                                if row.is_empty() {
                                    local_zeros += 1;
                                } else {
                                    local_seen.push(verify_tagged_payload(row));
                                }
                            }
                        }
                        TryGetMany::Empty => thread::yield_now(),
                        TryGetMany::Closed => break,
                        TryGetMany::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                    },
                }
            }
            (local_zeros, local_seen)
        }));
    }

    for h in prod_handles {
        h.join().expect("producer join");
    }
    ring.close();

    let mut zeros_total = 0usize;
    let mut seen_counts = [vec![0usize; ITERS], vec![0usize; ITERS]];
    for h in cons_handles {
        let (z, items) = h.join().expect("consumer join");
        zeros_total += z;
        for (pid, seq) in items {
            assert!(pid < 2 && seq < ITERS);
            assert_ne!(seq % 5, 0);
            seen_counts[pid][seq] += 1;
        }
    }
    assert_eq!(zeros_total, 2 * expected_zeros_per_producer);
    for (pid, counts) in seen_counts.iter().enumerate() {
        for (seq, &count) in counts.iter().enumerate() {
            let expected = usize::from(!seq.is_multiple_of(5));
            assert_eq!(count, expected, "pid={pid} seq={seq} count mismatch");
        }
    }
}

#[test]
fn miri_mt_shared_ring_fixed_2p2c() {
    let ring = SharedRing::create_fixed(4, 8).expect("shared fixed ring");
    let (name, cap, rec_sz) = ring.descriptor();

    let mut prod_handles = Vec::new();
    for pid in 0..2usize {
        let p_ring = SharedRing::open_fixed(name, cap, rec_sz).expect("fixed producer open");
        prod_handles.push(thread::spawn(move || {
            let mut seq = 0usize;
            while seq < ITERS {
                if seq + 1 < ITERS && seq.is_multiple_of(3) {
                    let mut batch = [0u8; 16];
                    fill_tagged_payload(&mut batch[..8], pid, seq);
                    fill_tagged_payload(&mut batch[8..16], pid, seq + 1);
                    let mut sent = 0usize;
                    while sent < 2 {
                        match unsafe {
                            p_ring.try_put_batch_from_ptr(
                                batch[sent * 8..].as_ptr(),
                                8,
                                2 - sent,
                                false,
                            )
                        } {
                            TryPutMany::Stored(n) => sent += n,
                            TryPutMany::Full => thread::yield_now(),
                            TryPutMany::Closed => panic!("unexpected close"),
                        }
                    }
                    seq += 2;
                } else {
                    let mut rec = [0u8; 8];
                    fill_tagged_payload(&mut rec, pid, seq);
                    loop {
                        match unsafe { p_ring.try_put_fixed_from_ptr(rec.as_ptr()) } {
                            TryPut::Stored => break,
                            TryPut::Full => thread::yield_now(),
                            TryPut::Closed => panic!("unexpected close"),
                        }
                    }
                    seq += 1;
                }
            }
        }));
    }

    let mut cons_handles = Vec::new();
    for cid in 0..2usize {
        let c_ring = SharedRing::open_fixed(name, cap, rec_sz).expect("fixed consumer open");
        cons_handles.push(thread::spawn(move || {
            let mut seen = Vec::new();
            let mut rec = [0u8; 8];
            let mut batch = [0u8; 16];
            let mut step = cid;
            loop {
                step = step.wrapping_add(1);
                match step % 3 {
                    0 => match unsafe { c_ring.try_get_into_ptr(rec.as_mut_ptr(), 8, true) } {
                        TryGetInto::Loaded(n) => {
                            assert_eq!(n, 8);
                            seen.push(verify_tagged_payload(&rec));
                        }
                        TryGetInto::Empty => thread::yield_now(),
                        TryGetInto::Closed => break,
                        TryGetInto::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                    },
                    1 => match c_ring.try_claim_get(true) {
                        TryGetClaim::Loaded(msg) => {
                            seen.push(verify_tagged_payload(msg.as_slice()))
                        }
                        TryGetClaim::Empty => thread::yield_now(),
                        TryGetClaim::Closed => break,
                    },
                    _ => match unsafe {
                        c_ring.try_get_batch_into_ptr(batch.as_mut_ptr(), 8, None, false, true, 2)
                    } {
                        TryGetMany::Loaded(n) => {
                            for i in 0..n {
                                seen.push(verify_tagged_payload(&batch[i * 8..(i + 1) * 8]));
                            }
                        }
                        TryGetMany::Empty => thread::yield_now(),
                        TryGetMany::Closed => break,
                        TryGetMany::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                    },
                }
            }
            seen
        }));
    }

    for h in prod_handles {
        h.join().expect("fixed producer join");
    }
    ring.close();

    let mut seen_counts = [vec![0usize; ITERS], vec![0usize; ITERS]];
    for h in cons_handles {
        for (pid, seq) in h.join().expect("fixed consumer join") {
            assert!(pid < 2 && seq < ITERS);
            seen_counts[pid][seq] += 1;
        }
    }
    for counts in &seen_counts {
        for &count in counts {
            assert_eq!(count, 1);
        }
    }
}

#[test]
fn miri_mt_spsc_ring_1p1c() {
    let total = ITERS * 2;
    let ring = Arc::new(SpscRing::create(4, 16).expect("spsc ring"));
    let prod_ring = Arc::clone(&ring);

    let prod = thread::spawn(move || {
        let empty: &[u8] = &[];
        let mut seq = 0usize;
        while seq < total {
            if seq.is_multiple_of(7) {
                loop {
                    match unsafe { prod_ring.try_put_from_ptr(empty.as_ptr(), 0) } {
                        TryPut::Stored => break,
                        TryPut::Full => thread::yield_now(),
                        TryPut::Closed => panic!("unexpected close"),
                    }
                }
                seq += 1;
            } else if seq % 4 == 1 {
                let len = 5 + (seq % 12);
                loop {
                    match prod_ring.try_claim_put() {
                        SpscTryPutClaim::Claimed(mut slot) => {
                            fill_tagged_payload(&mut slot.as_mut_slice()[..len], 0, seq);
                            slot.publish(len);
                            break;
                        }
                        SpscTryPutClaim::Full => thread::yield_now(),
                        SpscTryPutClaim::Closed => panic!("unexpected close"),
                    }
                }
                seq += 1;
            } else if seq + 1 < total && !(seq + 1).is_multiple_of(7) && seq % 4 == 2 {
                let len_a = 5 + (seq % 12);
                let len_b = 5 + ((seq + 1) % 12);
                let mut a = vec![0u8; len_a];
                let mut b = vec![0u8; len_b];
                fill_tagged_payload(&mut a, 0, seq);
                fill_tagged_payload(&mut b, 0, seq + 1);
                let slices = [
                    (a.as_ptr() as usize, a.len()),
                    (b.as_ptr() as usize, b.len()),
                ];
                let mut sent = 0usize;
                while sent < 2 {
                    match unsafe { prod_ring.try_put_many_from_slices(&slices[sent..]) } {
                        TryPutMany::Stored(n) => sent += n,
                        TryPutMany::Full => thread::yield_now(),
                        TryPutMany::Closed => panic!("unexpected close"),
                    }
                }
                seq += 2;
            } else {
                let len = 5 + (seq % 12);
                let mut buf = vec![0u8; len];
                fill_tagged_payload(&mut buf, 0, seq);
                loop {
                    match unsafe { prod_ring.try_put_from_ptr(buf.as_ptr(), buf.len()) } {
                        TryPut::Stored => break,
                        TryPut::Full => thread::yield_now(),
                        TryPut::Closed => panic!("unexpected close"),
                    }
                }
                seq += 1;
            }
        }
        prod_ring.close();
    });

    let cons_ring = Arc::clone(&ring);
    let cons = thread::spawn(move || {
        let mut expected_seq = 0usize;
        let mut scratch = [0u8; 16];
        let mut batch_buf = [0u8; 32];
        let mut batch_lens = [0u64; 2];
        loop {
            match expected_seq % 4 {
                0 => match unsafe { cons_ring.try_get_into_ptr(scratch.as_mut_ptr(), 16) } {
                    TryGetInto::Loaded(n) => {
                        if expected_seq.is_multiple_of(7) {
                            assert_eq!(n, 0);
                        } else {
                            let (pid, seq) = verify_tagged_payload(&scratch[..n]);
                            assert_eq!((pid, seq), (0, expected_seq));
                        }
                        expected_seq += 1;
                    }
                    TryGetInto::Empty => thread::yield_now(),
                    TryGetInto::Closed => break,
                    TryGetInto::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                },
                1 => match cons_ring.try_claim_get() {
                    SpscTryGetClaim::Loaded(msg) => {
                        let s = msg.as_slice();
                        if expected_seq.is_multiple_of(7) {
                            assert!(s.is_empty());
                        } else {
                            let (pid, seq) = verify_tagged_payload(s);
                            assert_eq!((pid, seq), (0, expected_seq));
                        }
                        expected_seq += 1;
                    }
                    SpscTryGetClaim::Empty => thread::yield_now(),
                    SpscTryGetClaim::Closed => break,
                },
                2 => match cons_ring.try_claim_get_many(2) {
                    SpscTryGetManyClaim::Loaded(msgs) => {
                        for i in 0..msgs.len() {
                            let s = msgs.as_slice(i);
                            if expected_seq.is_multiple_of(7) {
                                assert!(s.is_empty());
                            } else {
                                let (pid, seq) = verify_tagged_payload(s);
                                assert_eq!((pid, seq), (0, expected_seq));
                            }
                            expected_seq += 1;
                        }
                    }
                    SpscTryGetManyClaim::Empty => thread::yield_now(),
                    SpscTryGetManyClaim::Closed => break,
                },
                _ => match unsafe {
                    cons_ring.try_get_batch_into_ptr(
                        batch_buf.as_mut_ptr(),
                        16,
                        Some(batch_lens.as_mut_ptr()),
                        true,
                        2,
                    )
                } {
                    TryGetMany::Loaded(n) => {
                        for i in 0..n {
                            let len = batch_lens[i] as usize;
                            let row = &batch_buf[i * 16..i * 16 + len];
                            if expected_seq.is_multiple_of(7) {
                                assert!(row.is_empty());
                            } else {
                                let (pid, seq) = verify_tagged_payload(row);
                                assert_eq!((pid, seq), (0, expected_seq));
                            }
                            expected_seq += 1;
                        }
                    }
                    TryGetMany::Empty => thread::yield_now(),
                    TryGetMany::Closed => break,
                    TryGetMany::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                },
            }
        }
        assert_eq!(expected_seq, total);
    });

    prod.join().expect("spsc prod join");
    cons.join().expect("spsc cons join");
}

#[test]
fn miri_mt_fixed_spsc_ring_1p1c() {
    let total = ITERS * 2;
    let ring = Arc::new(FixedSpscRing::create(4, 8).expect("fixed spsc ring"));
    let prod_ring = Arc::clone(&ring);

    let prod = thread::spawn(move || {
        let mut seq = 0usize;
        while seq < total {
            if seq + 1 < total && seq.is_multiple_of(4) {
                let mut batch = [0u8; 16];
                fill_tagged_payload(&mut batch[..8], 0, seq);
                fill_tagged_payload(&mut batch[8..16], 0, seq + 1);
                let mut sent = 0usize;
                while sent < 2 {
                    match unsafe {
                        prod_ring.try_put_batch_from_ptr(batch[sent * 8..].as_ptr(), 2 - sent)
                    } {
                        TryPutMany::Stored(n) => sent += n,
                        TryPutMany::Full => thread::yield_now(),
                        TryPutMany::Closed => panic!("unexpected close"),
                    }
                }
                seq += 2;
            } else if seq % 4 == 2 {
                loop {
                    match prod_ring.try_claim_put() {
                        FixedSpscTryPutClaim::Claimed(mut slot) => {
                            fill_tagged_payload(slot.as_mut_slice(), 0, seq);
                            slot.publish();
                            break;
                        }
                        FixedSpscTryPutClaim::Full => thread::yield_now(),
                        FixedSpscTryPutClaim::Closed => panic!("unexpected close"),
                    }
                }
                seq += 1;
            } else {
                let mut rec = [0u8; 8];
                fill_tagged_payload(&mut rec, 0, seq);
                loop {
                    match unsafe { prod_ring.try_put_from_ptr(rec.as_ptr()) } {
                        TryPut::Stored => break,
                        TryPut::Full => thread::yield_now(),
                        TryPut::Closed => panic!("unexpected close"),
                    }
                }
                seq += 1;
            }
        }
        prod_ring.close();
    });

    let cons_ring = Arc::clone(&ring);
    let cons = thread::spawn(move || {
        let mut expected_seq = 0usize;
        let mut rec = [0u8; 8];
        let mut batch = [0u8; 16];
        let mut lens = [0u64; 2];
        loop {
            match expected_seq % 4 {
                0 => match unsafe { cons_ring.try_get_into_ptr(rec.as_mut_ptr()) } {
                    TryGetFixedInto::Loaded(n) => {
                        assert_eq!(n, 8);
                        assert_eq!(verify_tagged_payload(&rec), (0, expected_seq));
                        expected_seq += 1;
                    }
                    TryGetFixedInto::Empty => thread::yield_now(),
                    TryGetFixedInto::Closed => break,
                },
                1 => match cons_ring.try_claim_get() {
                    FixedSpscTryGetClaim::Loaded(claimed) => {
                        assert_eq!(verify_tagged_payload(claimed.as_slice()), (0, expected_seq));
                        expected_seq += 1;
                    }
                    FixedSpscTryGetClaim::Empty => thread::yield_now(),
                    FixedSpscTryGetClaim::Closed => break,
                },
                2 => match cons_ring.try_claim_get_many(2) {
                    FixedSpscTryGetManyClaim::Loaded(claimed) => {
                        for i in 0..claimed.len() {
                            assert_eq!(
                                verify_tagged_payload(claimed.as_slice(i)),
                                (0, expected_seq)
                            );
                            expected_seq += 1;
                        }
                    }
                    FixedSpscTryGetManyClaim::Empty => thread::yield_now(),
                    FixedSpscTryGetManyClaim::Closed => break,
                },
                _ => match unsafe {
                    cons_ring.try_get_batch_into_ptr(batch.as_mut_ptr(), Some(lens.as_mut_ptr()), 2)
                } {
                    TryGetManyFixedInto::Loaded(n) => {
                        for i in 0..n {
                            assert_eq!(lens[i], 8);
                            assert_eq!(
                                verify_tagged_payload(&batch[i * 8..(i + 1) * 8]),
                                (0, expected_seq)
                            );
                            expected_seq += 1;
                        }
                    }
                    TryGetManyFixedInto::Empty => thread::yield_now(),
                    TryGetManyFixedInto::Closed => break,
                },
            }
        }
        assert_eq!(expected_seq, total);
    });

    prod.join().expect("fixed spsc prod join");
    cons.join().expect("fixed spsc cons join");
}

#[test]
fn miri_mt_close_while_contending() {
    // 1) SharedRing 2P x 2C close while contending (plus waiter parking via run_wait_slice).
    let shared = Arc::new(SharedRing::create(4, 8).expect("shared ring"));
    let shared_sent = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();

    for pid in 0..2usize {
        let r = Arc::clone(&shared);
        let sent = Arc::clone(&shared_sent);
        handles.push(thread::spawn(move || {
            let mut seq = 0usize;
            while seq < ITERS {
                let mut rec = [0u8; 8];
                fill_tagged_payload(&mut rec, pid, seq);
                if pid == 0 {
                    // Exercise producer WaiterRegistration + close/notify wakeup via run_wait_slice.
                    let outcome = run_wait_slice(r.header(), false, false, None, || {
                        match unsafe { r.try_put_from_ptr(rec.as_ptr(), rec.len()) } {
                            TryPut::Stored => {
                                sent.fetch_add(1, Ordering::Release);
                                ParkAttempt::Ready(true)
                            }
                            TryPut::Full => ParkAttempt::Pending,
                            TryPut::Closed => ParkAttempt::Closed,
                        }
                    });
                    match outcome {
                        WaitSliceOutcome::Ready(true) => seq += 1,
                        WaitSliceOutcome::CheckSignals => {}
                        WaitSliceOutcome::Closed => break,
                        WaitSliceOutcome::Ready(false) | WaitSliceOutcome::TimedOut => {
                            unreachable!()
                        }
                    }
                } else {
                    match unsafe { r.try_put_from_ptr(rec.as_ptr(), rec.len()) } {
                        TryPut::Stored => {
                            sent.fetch_add(1, Ordering::Release);
                            seq += 1;
                        }
                        TryPut::Full => thread::yield_now(),
                        TryPut::Closed => break,
                    }
                }
            }
        }));
    }

    for cid in 0..2usize {
        let r = Arc::clone(&shared);
        handles.push(thread::spawn(move || {
            let mut rec = [0u8; 8];
            loop {
                if cid == 0 {
                    // Exercise WaiterRegistration + close wakeup via run_wait_slice.
                    let outcome = run_wait_slice(r.header(), true, false, None, || {
                        match unsafe { r.try_get_into_ptr(rec.as_mut_ptr(), rec.len(), false) } {
                            TryGetInto::Loaded(n) => {
                                let _ = verify_tagged_payload(&rec[..n]);
                                ParkAttempt::Ready(true)
                            }
                            TryGetInto::Empty => ParkAttempt::Pending,
                            TryGetInto::Closed => ParkAttempt::Closed,
                            TryGetInto::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                        }
                    });
                    match outcome {
                        WaitSliceOutcome::Ready(true) | WaitSliceOutcome::CheckSignals => {}
                        WaitSliceOutcome::Closed => break,
                        WaitSliceOutcome::Ready(false) | WaitSliceOutcome::TimedOut => {
                            unreachable!()
                        }
                    }
                } else {
                    match unsafe { r.try_get_into_ptr(rec.as_mut_ptr(), rec.len(), false) } {
                        TryGetInto::Loaded(n) => {
                            let _ = verify_tagged_payload(&rec[..n]);
                        }
                        TryGetInto::Empty => thread::yield_now(),
                        TryGetInto::Closed => break,
                        TryGetInto::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
                    }
                }
            }
        }));
    }

    let closer_shared = Arc::clone(&shared);
    let closer_sent = Arc::clone(&shared_sent);
    let closer = thread::spawn(move || {
        while closer_sent.load(Ordering::Acquire) < 4 {
            thread::yield_now();
        }
        closer_shared.close();
    });

    closer.join().expect("closer join");
    for h in handles {
        h.join().expect("contender join");
    }
    assert!(shared.is_closed());
    assert_eq!(shared.header().consumer_waiters.load(Ordering::Acquire), 0);
    assert_eq!(shared.header().producer_waiters.load(Ordering::Acquire), 0);

    // 2) SpscRing 1P x 1C close while producer contends with closer and consumer drains.
    let spsc = Arc::new(SpscRing::create(4, 8).expect("spsc ring"));
    let spsc_sent = Arc::new(AtomicUsize::new(0));
    let sp_prod_r = Arc::clone(&spsc);
    let sp_prod_sent = Arc::clone(&spsc_sent);
    let sp_prod = thread::spawn(move || {
        for seq in 0..ITERS {
            let mut rec = [0u8; 8];
            fill_tagged_payload(&mut rec, 0, seq);
            loop {
                match unsafe { sp_prod_r.try_put_from_ptr(rec.as_ptr(), rec.len()) } {
                    TryPut::Stored => {
                        sp_prod_sent.fetch_add(1, Ordering::Release);
                        break;
                    }
                    TryPut::Full => thread::yield_now(),
                    TryPut::Closed => return,
                }
            }
        }
    });

    let sp_cons_r = Arc::clone(&spsc);
    let sp_cons = thread::spawn(move || {
        let mut rec = [0u8; 8];
        let mut last_seq = None;
        loop {
            match unsafe { sp_cons_r.try_get_into_ptr(rec.as_mut_ptr(), rec.len()) } {
                TryGetInto::Loaded(n) => {
                    let (pid, seq) = verify_tagged_payload(&rec[..n]);
                    assert_eq!(pid, 0);
                    if let Some(prev) = last_seq {
                        assert_eq!(seq, prev + 1);
                    }
                    last_seq = Some(seq);
                }
                TryGetInto::Empty => thread::yield_now(),
                TryGetInto::Closed => break,
                TryGetInto::PayloadTooLarge(n) => panic!("unexpected oversize {n}"),
            }
        }
    });

    while spsc_sent.load(Ordering::Acquire) < 4 {
        thread::yield_now();
    }
    spsc.close();
    sp_prod.join().expect("spsc prod join");
    sp_cons.join().expect("spsc cons join");
    assert!(spsc.is_closed());

    // 3) FixedSpscRing 1P x 1C close while contending.
    let fspsc = Arc::new(FixedSpscRing::create(4, 8).expect("fixed spsc ring"));
    let fs_sent = Arc::new(AtomicUsize::new(0));
    let fs_prod_r = Arc::clone(&fspsc);
    let fs_prod_sent = Arc::clone(&fs_sent);
    let fs_prod = thread::spawn(move || {
        for seq in 0..ITERS {
            let mut rec = [0u8; 8];
            fill_tagged_payload(&mut rec, 0, seq);
            loop {
                match unsafe { fs_prod_r.try_put_from_ptr(rec.as_ptr()) } {
                    TryPut::Stored => {
                        fs_prod_sent.fetch_add(1, Ordering::Release);
                        break;
                    }
                    TryPut::Full => thread::yield_now(),
                    TryPut::Closed => return,
                }
            }
        }
    });

    let fs_cons_r = Arc::clone(&fspsc);
    let fs_cons = thread::spawn(move || {
        let mut rec = [0u8; 8];
        let mut last_seq = None;
        loop {
            match unsafe { fs_cons_r.try_get_into_ptr(rec.as_mut_ptr()) } {
                TryGetFixedInto::Loaded(n) => {
                    assert_eq!(n, 8);
                    let (pid, seq) = verify_tagged_payload(&rec);
                    assert_eq!(pid, 0);
                    if let Some(prev) = last_seq {
                        assert_eq!(seq, prev + 1);
                    }
                    last_seq = Some(seq);
                }
                TryGetFixedInto::Empty => thread::yield_now(),
                TryGetFixedInto::Closed => break,
            }
        }
    });

    while fs_sent.load(Ordering::Acquire) < 4 {
        thread::yield_now();
    }
    fspsc.close();
    fs_prod.join().expect("fixed spsc prod join");
    fs_cons.join().expect("fixed spsc cons join");
    assert!(fspsc.is_closed());
}
