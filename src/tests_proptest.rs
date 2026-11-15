#![cfg(not(loom))]

use crate::fixed_spsc_ring::{
    FixedSpscRing, FixedSpscTryGetClaim, FixedSpscTryGetManyClaim, FixedSpscTryPutClaim,
};
use crate::layout::{os_page_size, Header};
use crate::ring::{
    ClaimedMessage, SharedRing, TryGetClaim, TryGetFixedInto, TryGetInto, TryGetMany,
    TryGetManyClaim, TryGetManyFixedInto, TryPut, TryPutMany,
};
use crate::spsc_ring::{SpscRing, SpscTryGetClaim, SpscTryGetManyClaim, SpscTryPutClaim};
use crate::test_hooks;
use crate::wait::{run_wait_slice, ParkAttempt, WaitSliceOutcome, SIGNAL_CHECK_QUANTUM};
use std::collections::{BTreeMap, VecDeque};
use std::mem::align_of;
use std::ptr::NonNull;
use std::sync::Arc;

const SENTINEL_BYTE: u8 = 0xA5;
const INLINE_LIMIT_BYTES: usize = 64 * 1024;
const OVERSIZE_MIN_BYTES: usize = INLINE_LIMIT_BYTES + 1;
const OVERSIZE_MAX_BYTES: usize = 68 * 1024;

struct OversizeRecheckGuard;

impl OversizeRecheckGuard {
    fn install<F: FnOnce() + 'static>(hook: F) -> Self {
        test_hooks::set_oversize_recheck(hook);
        Self
    }
}

impl Drop for OversizeRecheckGuard {
    fn drop(&mut self) {
        test_hooks::clear_oversize_recheck();
    }
}

#[test]
fn checked_batch_retries_the_new_head_before_reporting_closed() {
    let ring = Arc::new(SharedRing::create(2, 8).unwrap());
    for payload in [b"oversize".as_slice(), b"ok"] {
        assert_eq!(
            unsafe { ring.try_put_from_ptr(payload.as_ptr(), payload.len()) },
            TryPut::Stored
        );
    }
    ring.close();

    // Schedule the other consumer between the oversized length read and the
    // cursor recheck. Both consumers run the real queue code in a fixed order.
    let other_consumer = Arc::clone(&ring);
    let _recheck_guard = OversizeRecheckGuard::install(move || {
        let TryGetClaim::Loaded(head) = other_consumer.try_claim_get(false) else {
            panic!("the competing consumer must receive the oversized head");
        };
        assert_eq!(head.as_slice(), b"oversize");
    });

    let mut out = [0; 2];
    let mut receive =
        || unsafe { ring.try_get_batch_into_ptr(out.as_mut_ptr(), 2, None, true, false, 1) };
    assert_eq!(receive(), TryGetMany::Loaded(1));
    assert_eq!(receive(), TryGetMany::Closed);
    assert_eq!(&out, b"ok");
}

#[test]
fn attaching_does_not_writable_prefault_live_pages() {
    let ring = SharedRing::create(2, os_page_size()).unwrap();
    let payload = b"still queued";
    assert_eq!(
        unsafe { ring.try_put_from_ptr(payload.as_ptr(), payload.len()) },
        TryPut::Stored
    );
    let (name, capacity, size) = ring.descriptor();
    test_hooks::reset_writable_prefaults();
    let peer = SharedRing::open(name, capacity, size).unwrap();
    // Comparing payload values alone misses an atomic read-modify-write of zero.
    assert_eq!(
        test_hooks::writable_prefaults(),
        0,
        "attach touched live pages for writing"
    );
    let TryGetClaim::Loaded(head) = peer.try_claim_get(false) else {
        panic!("the original message must remain readable through the peer");
    };
    assert_eq!(head.as_slice(), payload);
}

#[test]
fn partial_progress_still_observes_the_timeout() {
    let header = Header::new(2, 8, 0);
    let deadline = std::time::Instant::now();
    let mut remaining = 65_536;
    let outcome = run_wait_slice(&header, false, true, Some(deadline), || {
        if remaining == 0 {
            return ParkAttempt::Ready(());
        }
        remaining -= 1;
        ParkAttempt::MadeProgress
    });
    assert!(matches!(outcome, WaitSliceOutcome::TimedOut));
}

#[test]
fn partial_progress_yields_for_python_signal_checks() {
    let header = Header::new(2, 8, 0);
    let mut attempts = 0;
    let outcome = run_wait_slice(&header, false, true, None, || {
        attempts += 1;
        if attempts == 1 {
            // Cross the signal interval during the first successful chunk.
            std::thread::sleep(2 * SIGNAL_CHECK_QUANTUM);
        }
        if attempts == 65_536 {
            return ParkAttempt::Ready(());
        }
        ParkAttempt::MadeProgress
    });
    assert!(matches!(outcome, WaitSliceOutcome::CheckSignals));
}

#[test]
fn dimension_validation_rejects_zero_and_mpmc_capacity_one() {
    // MPMC rings require capacity >= 2 and size >= 1 (layout rejects capacity=1 and size=0).
    assert!(SharedRing::create(0, 8).is_err());
    assert!(SharedRing::create(1, 8).is_err());
    assert!(SharedRing::create(2, 0).is_err());
    assert!(SharedRing::create_fixed(0, 8).is_err());
    assert!(SharedRing::create_fixed(1, 8).is_err());
    assert!(SharedRing::create_fixed(2, 0).is_err());

    // SPSC variable and fixed rings support capacity = 1, while still rejecting 0 capacity/size.
    assert!(SpscRing::create(0, 8).is_err());
    assert!(SpscRing::create(1, 0).is_err());
    assert!(FixedSpscRing::create(0, 8).is_err());
    assert!(FixedSpscRing::create(1, 0).is_err());
}

#[derive(Clone, Debug)]
enum PayloadSpec {
    Literal(Vec<u8>),
    Pattern { len: usize, seed: u64 },
}

impl PayloadSpec {
    fn materialize(&self, max_len: usize) -> Vec<u8> {
        match self {
            Self::Literal(bytes) => {
                let len = bytes.len().min(max_len);
                bytes[..len].to_vec()
            }
            Self::Pattern { len, seed } => make_payload((*len).min(max_len), *seed),
        }
    }

    fn materialize_exact(&self, exact_len: usize) -> Vec<u8> {
        match self {
            Self::Literal(bytes) if bytes.len() == exact_len => bytes.clone(),
            Self::Literal(bytes) => {
                let mut seed = exact_len as u64;
                for &b in bytes {
                    seed = seed.rotate_left(7) ^ (b as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                }
                make_payload(exact_len, seed)
            }
            Self::Pattern { seed, .. } => make_payload(exact_len, *seed),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum LengthsOutMode {
    Aligned,
    Unaligned,
    None,
}

#[derive(Clone, Debug)]
enum RingOp {
    Put(PayloadSpec),
    Get,
    PutBatchSlices(Vec<PayloadSpec>),
    PutBatchPtr {
        item: PayloadSpec,
        count: usize,
    },
    PutRepeated {
        item: PayloadSpec,
        count: usize,
    },
    GetBatch {
        max_count: usize,
        use_claim: bool,
    },
    GetBatchCheckedStride {
        max_count: usize,
        target_stride: usize,
        check_stride: bool,
        lengths_mode: LengthsOutMode,
    },
    ClaimPutCommit(PayloadSpec),
    ClaimPutCancel(PayloadSpec),
    ClaimGetCommit,
    ClaimGetCancel,
    Close {
        close_via_peer: bool,
    },
}

#[derive(Clone, Debug)]
enum MpmcOp {
    Ring(RingOp),
    HoldClaimGet,
    ReleasePinnedClaim(usize),
    GetSmallProbe(usize),
}

fn make_payload(len: usize, seed: u64) -> Vec<u8> {
    let mut state =
        seed ^ ((len as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ 0xA076_1D64_78BD_642F;
    let mut out = vec![0u8; len];
    for (idx, byte) in out.iter_mut().enumerate() {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state ^ ((idx as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9));
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        *byte = (z ^ (z >> 31)) as u8;
    }
    out
}

fn assert_all_sentinel(slice: &[u8]) {
    assert!(
        slice.iter().all(|&b| b == SENTINEL_BYTE),
        "sentinel bytes were overwritten"
    );
}

fn pack_uniform_buffer(payload: &[u8], count: usize) -> Vec<u8> {
    if payload.is_empty() || count == 0 {
        return Vec::new();
    }
    let mut buf = Vec::with_capacity(payload.len() * count);
    for _ in 0..count {
        buf.extend_from_slice(payload);
    }
    buf
}

fn source_ptr_for_uniform(buf: &[u8], stride: usize, count: usize) -> *const u8 {
    if count == 0 || stride == 0 {
        NonNull::<u8>::dangling().as_ptr()
    } else {
        buf.as_ptr()
    }
}

fn build_slice_descriptors(items: &[Vec<u8>]) -> Vec<(usize, usize)> {
    items
        .iter()
        .map(|p| (p.as_ptr() as usize, p.len()))
        .collect()
}

struct LengthsScratch {
    storage: Vec<u8>,
    offset: usize,
    slots: usize,
    present: bool,
}

impl LengthsScratch {
    fn new(count: usize, mode: LengthsOutMode) -> Self {
        let align = align_of::<u64>();
        match mode {
            LengthsOutMode::None => Self {
                storage: Vec::new(),
                offset: 0,
                slots: 0,
                present: false,
            },
            LengthsOutMode::Aligned => {
                let mut storage = vec![0xFFu8; count * 8 + 16];
                let addr = storage.as_ptr() as usize;
                let mask = align - 1;
                let offset = (align - (addr & mask)) & mask;
                for byte in &mut storage[offset..offset + count * 8] {
                    *byte = 0xAA;
                }
                Self {
                    storage,
                    offset,
                    slots: count,
                    present: true,
                }
            }
            LengthsOutMode::Unaligned => {
                let mut storage = vec![0xFFu8; count * 8 + 16];
                let addr = storage.as_ptr() as usize;
                let offset = if addr.is_multiple_of(align) { 1 } else { 0 };
                for byte in &mut storage[offset..offset + count * 8] {
                    *byte = 0xAA;
                }
                Self {
                    storage,
                    offset,
                    slots: count,
                    present: true,
                }
            }
        }
    }

    fn as_mut_ptr(&mut self) -> Option<*mut u64> {
        if !self.present {
            return None;
        }
        Some(unsafe { self.storage.as_mut_ptr().add(self.offset).cast::<u64>() })
    }

    fn verify(&self, expected: &[u64]) {
        if !self.present {
            return;
        }
        let written = expected.len();
        unsafe {
            let base = self.storage.as_ptr().add(self.offset).cast::<u64>();
            for (i, &exp_len) in expected.iter().enumerate() {
                let actual = std::ptr::read_unaligned(base.add(i));
                assert_eq!(actual, exp_len, "length mismatch at batch index {i}");
            }
        }
        let written_end = self.offset + written * 8;
        let alloc_end = self.offset + self.slots * 8;
        assert!(
            self.storage[..self.offset].iter().all(|&b| b == 0xFF),
            "lengths prefix guard overwritten"
        );
        assert!(
            self.storage[written_end..alloc_end]
                .iter()
                .all(|&b| b == 0xAA),
            "unwritten lengths slots overwritten"
        );
        assert!(
            self.storage[alloc_end..].iter().all(|&b| b == 0xFF),
            "lengths tail guard overwritten"
        );
    }
}

struct QueueRefModel {
    capacity: usize,
    queue: VecDeque<Vec<u8>>,
    closed: bool,
}

impl QueueRefModel {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            queue: VecDeque::with_capacity(capacity),
            closed: false,
        }
    }

    fn len(&self) -> usize {
        self.queue.len()
    }

    fn expected_put(&mut self, payload: Vec<u8>) -> TryPut {
        if self.closed {
            TryPut::Closed
        } else if self.queue.len() == self.capacity {
            TryPut::Full
        } else {
            self.queue.push_back(payload);
            TryPut::Stored
        }
    }

    fn expected_put_many(&mut self, payloads: &[Vec<u8>]) -> TryPutMany {
        if self.closed {
            return TryPutMany::Closed;
        }
        if payloads.is_empty() {
            return TryPutMany::Stored(0);
        }
        let free = self.capacity - self.queue.len();
        if free == 0 {
            return TryPutMany::Full;
        }
        let n = payloads.len().min(free);
        for item in &payloads[..n] {
            self.queue.push_back(item.clone());
        }
        TryPutMany::Stored(n)
    }

    fn expected_put_repeated(&mut self, payload: &[u8], count: usize) -> TryPutMany {
        if self.closed {
            return TryPutMany::Closed;
        }
        if count == 0 {
            return TryPutMany::Stored(0);
        }
        let free = self.capacity - self.queue.len();
        if free == 0 {
            return TryPutMany::Full;
        }
        let n = count.min(free);
        for _ in 0..n {
            self.queue.push_back(payload.to_vec());
        }
        TryPutMany::Stored(n)
    }
}

struct MpmcRefModel {
    capacity: usize,
    slot_size: usize,
    fixed_records: bool,
    queue: VecDeque<Vec<u8>>,
    closed: bool,
    enq_pos: u64,
    deq_pos: u64,
    pinned: BTreeMap<u64, Vec<u8>>,
}

impl MpmcRefModel {
    fn new(capacity: usize, slot_size: usize, fixed_records: bool) -> Self {
        Self {
            capacity,
            slot_size,
            fixed_records,
            queue: VecDeque::with_capacity(capacity),
            closed: false,
            enq_pos: 0,
            deq_pos: 0,
            pinned: BTreeMap::new(),
        }
    }

    fn contiguous_free_slots(&self) -> usize {
        let cap = self.capacity as u64;
        let mut count = 0usize;
        for offset in 0..self.capacity {
            let pos = self.enq_pos + offset as u64;
            let free = if pos < cap {
                true
            } else {
                let prev = pos - cap;
                prev < self.deq_pos && !self.pinned.contains_key(&prev)
            };
            if !free {
                break;
            }
            count += 1;
        }
        count
    }

    fn expected_put(&mut self, payload: Vec<u8>) -> TryPut {
        if self.closed {
            return TryPut::Closed;
        }
        if self.contiguous_free_slots() == 0 {
            return TryPut::Full;
        }
        self.queue.push_back(payload);
        self.enq_pos += 1;
        TryPut::Stored
    }

    fn expected_put_many(&mut self, payloads: &[Vec<u8>]) -> TryPutMany {
        if self.closed {
            return TryPutMany::Closed;
        }
        if payloads.is_empty() {
            return TryPutMany::Stored(0);
        }
        let free = self.contiguous_free_slots();
        if free == 0 {
            return TryPutMany::Full;
        }
        let n = payloads.len().min(free);
        for item in &payloads[..n] {
            self.queue.push_back(item.clone());
        }
        self.enq_pos += n as u64;
        TryPutMany::Stored(n)
    }

    fn expected_put_repeated(&mut self, payload: &[u8], count: usize) -> TryPutMany {
        if self.closed {
            return TryPutMany::Closed;
        }
        if count == 0 {
            return TryPutMany::Stored(0);
        }
        let free = self.contiguous_free_slots();
        if free == 0 {
            return TryPutMany::Full;
        }
        let n = count.min(free);
        for _ in 0..n {
            self.queue.push_back(payload.to_vec());
        }
        self.enq_pos += n as u64;
        TryPutMany::Stored(n)
    }

    fn pop_one(&mut self) -> Option<Vec<u8>> {
        let item = self.queue.pop_front()?;
        self.deq_pos += 1;
        Some(item)
    }

    fn check_invariants(&self, producer: &SharedRing, peer: &SharedRing) {
        assert_eq!(producer.qsize(), self.queue.len());
        assert_eq!(peer.qsize(), self.queue.len());
        assert_eq!(producer.is_closed(), self.closed);
        assert_eq!(peer.is_closed(), self.closed);
        assert_eq!(self.enq_pos - self.deq_pos, self.queue.len() as u64);
    }
}

struct VarBatchCheckSpec {
    closed: bool,
    max_count: usize,
    target_stride: usize,
    check_stride: bool,
    slot_size: usize,
    lengths_mode: LengthsOutMode,
}

fn check_variable_get_batch_result(
    consumer_fn: impl FnOnce(*mut u8, Option<*mut u64>) -> TryGetMany,
    model_queue: &mut VecDeque<Vec<u8>>,
    spec: VarBatchCheckSpec,
) {
    let cap_bound = model_queue.len().max(1);
    let alloc_slots = spec.max_count.min(cap_bound).max(1);
    let mut target = vec![SENTINEL_BYTE; (alloc_slots * spec.target_stride).max(16) + 16];
    let mut lengths = LengthsScratch::new(alloc_slots, spec.lengths_mode);
    let got = consumer_fn(target.as_mut_ptr(), lengths.as_mut_ptr());

    if spec.max_count == 0 {
        assert_eq!(got, TryGetMany::Loaded(0));
        assert_all_sentinel(&target);
        lengths.verify(&[]);
        return;
    }
    if model_queue.is_empty() {
        let expected = if spec.closed {
            TryGetMany::Closed
        } else {
            TryGetMany::Empty
        };
        assert_eq!(got, expected);
        assert_all_sentinel(&target);
        lengths.verify(&[]);
        return;
    }
    if spec.check_stride
        && spec.target_stride < spec.slot_size
        && model_queue[0].len() > spec.target_stride
    {
        assert_eq!(got, TryGetMany::PayloadTooLarge(model_queue[0].len()));
        assert_all_sentinel(&target);
        lengths.verify(&[]);
        return;
    }

    let n = if spec.check_stride && spec.target_stride < spec.slot_size {
        let avail = spec.max_count.min(model_queue.len());
        let mut count = 0usize;
        while count < avail && model_queue[count].len() <= spec.target_stride {
            count += 1;
        }
        count
    } else {
        spec.max_count.min(model_queue.len())
    };
    assert_eq!(got, TryGetMany::Loaded(n));
    let mut exp_lengths = Vec::with_capacity(n);
    for i in 0..n {
        let expected = model_queue.pop_front().unwrap();
        exp_lengths.push(expected.len() as u64);
        let copy_len = expected.len().min(spec.target_stride);
        let row_start = i * spec.target_stride;
        assert_eq!(
            &target[row_start..row_start + copy_len],
            &expected[..copy_len]
        );
        assert_all_sentinel(&target[row_start + copy_len..row_start + spec.target_stride]);
    }
    assert_all_sentinel(&target[n * spec.target_stride..]);
    lengths.verify(&exp_lengths);
}

#[derive(Debug, Eq, PartialEq)]
enum FixedBatchOutcome {
    Loaded(usize),
    Empty,
    Closed,
}

impl From<TryGetManyFixedInto> for FixedBatchOutcome {
    fn from(value: TryGetManyFixedInto) -> Self {
        match value {
            TryGetManyFixedInto::Loaded(n) => Self::Loaded(n),
            TryGetManyFixedInto::Empty => Self::Empty,
            TryGetManyFixedInto::Closed => Self::Closed,
        }
    }
}

impl From<TryGetMany> for FixedBatchOutcome {
    fn from(value: TryGetMany) -> Self {
        match value {
            TryGetMany::Loaded(n) => Self::Loaded(n),
            TryGetMany::Empty => Self::Empty,
            TryGetMany::Closed => Self::Closed,
            TryGetMany::PayloadTooLarge(n) => {
                panic!("fixed-record batch reported PayloadTooLarge({n})")
            }
        }
    }
}

fn check_fixed_get_batch_result(
    consumer_fn: impl FnOnce(*mut u8, Option<*mut u64>) -> FixedBatchOutcome,
    model_queue: &mut VecDeque<Vec<u8>>,
    closed: bool,
    record_size: usize,
    max_count: usize,
    lengths_mode: LengthsOutMode,
) {
    let cap_bound = model_queue.len().max(1);
    let alloc_slots = max_count.min(cap_bound).max(1);
    let mut target = vec![SENTINEL_BYTE; alloc_slots * record_size + 16];
    let mut lengths = LengthsScratch::new(alloc_slots, lengths_mode);
    let got = consumer_fn(target.as_mut_ptr(), lengths.as_mut_ptr());

    if max_count == 0 {
        assert_eq!(got, FixedBatchOutcome::Loaded(0));
        assert_all_sentinel(&target);
        lengths.verify(&[]);
        return;
    }
    if model_queue.is_empty() {
        let expected = if closed {
            FixedBatchOutcome::Closed
        } else {
            FixedBatchOutcome::Empty
        };
        assert_eq!(got, expected);
        assert_all_sentinel(&target);
        lengths.verify(&[]);
        return;
    }

    let n = max_count.min(model_queue.len());
    assert_eq!(got, FixedBatchOutcome::Loaded(n));
    let mut exp_lengths = Vec::with_capacity(n);
    for i in 0..n {
        let expected = model_queue.pop_front().unwrap();
        exp_lengths.push(record_size as u64);
        let start = i * record_size;
        assert_eq!(&target[start..start + record_size], expected.as_slice());
    }
    assert_all_sentinel(&target[n * record_size..]);
    lengths.verify(&exp_lengths);
}

fn verify_spsc_invariants(producer: &SpscRing, consumer: &SpscRing, model: &QueueRefModel) {
    assert_eq!(producer.qsize(), model.len());
    assert_eq!(consumer.qsize(), model.len());
    assert_eq!(producer.is_closed(), model.closed);
    assert_eq!(consumer.is_closed(), model.closed);
}

fn step_spsc_op(
    producer: &SpscRing,
    consumer: &SpscRing,
    model: &mut QueueRefModel,
    op: RingOp,
    slot_size: usize,
) {
    match op {
        RingOp::Put(spec) => {
            let payload = spec.materialize(slot_size);
            let got = unsafe { producer.try_put_from_ptr(payload.as_ptr(), payload.len()) };
            assert_eq!(got, model.expected_put(payload));
        }
        RingOp::Get => {
            let mut out = vec![SENTINEL_BYTE; slot_size + 16];
            let got = unsafe { consumer.try_get_into_ptr(out.as_mut_ptr(), slot_size) };
            match model.queue.pop_front() {
                None => {
                    let expected = if model.closed {
                        TryGetInto::Closed
                    } else {
                        TryGetInto::Empty
                    };
                    assert_eq!(got, expected);
                    assert_all_sentinel(&out);
                }
                Some(expected) => {
                    assert_eq!(got, TryGetInto::Loaded(expected.len()));
                    assert_eq!(&out[..expected.len()], expected.as_slice());
                    assert_all_sentinel(&out[expected.len()..]);
                }
            }
        }
        RingOp::PutBatchSlices(specs) => {
            let items: Vec<Vec<u8>> = specs.iter().map(|s| s.materialize(slot_size)).collect();
            let slices = build_slice_descriptors(&items);
            let got = unsafe { producer.try_put_many_from_slices(&slices) };
            assert_eq!(got, model.expected_put_many(&items));
        }
        RingOp::PutBatchPtr { item, count } => {
            let payload = item.materialize(slot_size);
            let count = count.min(model.capacity * 2);
            let flat = pack_uniform_buffer(&payload, count);
            let ptr = source_ptr_for_uniform(&flat, payload.len(), count);
            let got = unsafe { producer.try_put_batch_from_ptr(ptr, payload.len(), count) };
            assert_eq!(got, model.expected_put_repeated(&payload, count));
        }
        RingOp::PutRepeated { item, count } => {
            let payload = item.materialize(slot_size);
            let count = count.min(model.capacity * 2);
            let got = unsafe {
                producer.try_put_many_repeated_from_ptr(payload.as_ptr(), payload.len(), count)
            };
            assert_eq!(got, model.expected_put_repeated(&payload, count));
        }
        RingOp::GetBatch {
            max_count,
            use_claim,
        } => {
            let max_count = max_count.min(model.capacity * 2);
            if use_claim {
                match consumer.try_claim_get_many(max_count) {
                    SpscTryGetManyClaim::Loaded(claim) => {
                        let expected_n = if max_count == 0 {
                            0
                        } else {
                            assert!(!model.queue.is_empty());
                            max_count.min(model.queue.len())
                        };
                        assert_eq!(claim.len(), expected_n);
                        for i in 0..expected_n {
                            let expected = model.queue.pop_front().unwrap();
                            assert_eq!(claim.as_slice(i), expected.as_slice());
                        }
                    }
                    SpscTryGetManyClaim::Empty => {
                        assert!(max_count > 0 && model.queue.is_empty() && !model.closed);
                    }
                    SpscTryGetManyClaim::Closed => {
                        assert!(max_count > 0 && model.queue.is_empty() && model.closed);
                    }
                }
            } else {
                check_variable_get_batch_result(
                    |dst, len_ptr| unsafe {
                        consumer.try_get_batch_into_ptr(dst, slot_size, len_ptr, true, max_count)
                    },
                    &mut model.queue,
                    VarBatchCheckSpec {
                        closed: model.closed,
                        max_count,
                        target_stride: slot_size,
                        check_stride: true,
                        slot_size,
                        lengths_mode: LengthsOutMode::Aligned,
                    },
                );
            }
        }
        RingOp::GetBatchCheckedStride {
            max_count,
            target_stride,
            check_stride,
            lengths_mode,
        } => {
            let max_count = max_count.min(model.capacity * 2);
            let target_stride = target_stride % (slot_size + 1);
            check_variable_get_batch_result(
                |dst, len_ptr| unsafe {
                    consumer.try_get_batch_into_ptr(
                        dst,
                        target_stride,
                        len_ptr,
                        check_stride,
                        max_count,
                    )
                },
                &mut model.queue,
                VarBatchCheckSpec {
                    closed: model.closed,
                    max_count,
                    target_stride,
                    check_stride,
                    slot_size,
                    lengths_mode,
                },
            );
        }
        RingOp::ClaimPutCommit(spec) => {
            let payload = spec.materialize(slot_size);
            match producer.try_claim_put() {
                SpscTryPutClaim::Claimed(mut slot) => {
                    assert!(!model.closed && model.queue.len() < model.capacity);
                    assert_eq!(slot.as_mut_slice().len(), slot_size);
                    slot.as_mut_slice()[..payload.len()].copy_from_slice(&payload);
                    slot.publish(payload.len());
                    model.queue.push_back(payload);
                }
                SpscTryPutClaim::Full => {
                    assert!(!model.closed && model.queue.len() == model.capacity);
                }
                SpscTryPutClaim::Closed => {
                    assert!(model.closed);
                }
            }
        }
        RingOp::ClaimPutCancel(spec) => {
            let scribble = spec.materialize(slot_size);
            match producer.try_claim_put() {
                SpscTryPutClaim::Claimed(mut slot) => {
                    assert!(!model.closed && model.queue.len() < model.capacity);
                    slot.as_mut_slice()[..scribble.len()].copy_from_slice(&scribble);
                    // Intentionally leave unpublished so claim cancels on scope exit.
                }
                SpscTryPutClaim::Full => {
                    assert!(!model.closed && model.queue.len() == model.capacity);
                }
                SpscTryPutClaim::Closed => {
                    assert!(model.closed);
                }
            }
        }
        RingOp::ClaimGetCommit => match consumer.try_claim_get() {
            SpscTryGetClaim::Loaded(mut msg) => {
                let expected = model.queue.pop_front().expect("queue empty on Loaded");
                assert_eq!(msg.as_slice(), expected.as_slice());
                msg.release();
            }
            SpscTryGetClaim::Empty => {
                assert!(model.queue.is_empty() && !model.closed);
            }
            SpscTryGetClaim::Closed => {
                assert!(model.queue.is_empty() && model.closed);
            }
        },
        RingOp::ClaimGetCancel => {
            match consumer.try_claim_get_raw() {
                Ok((_pos, ptr_addr, len)) => {
                    let expected = model.queue.front().expect("queue empty on raw get claim");
                    let actual = unsafe { std::slice::from_raw_parts(ptr_addr as *const u8, len) };
                    assert_eq!(actual, expected.as_slice());
                }
                Err(TryGetInto::Empty) => assert!(model.queue.is_empty() && !model.closed),
                Err(TryGetInto::Closed) => assert!(model.queue.is_empty() && model.closed),
                Err(other) => panic!("unexpected raw claim error: {other:?}"),
            }
            if let Some(head) = model.queue.front() {
                if !head.is_empty() {
                    let mut probe = vec![SENTINEL_BYTE; head.len() + 4];
                    let got =
                        unsafe { consumer.try_get_into_ptr(probe.as_mut_ptr(), head.len() - 1) };
                    assert_eq!(got, TryGetInto::PayloadTooLarge(head.len()));
                    assert_all_sentinel(&probe);
                }
            }
        }
        RingOp::Close { close_via_peer } => {
            if close_via_peer {
                consumer.close();
            } else {
                producer.close();
            }
            model.closed = true;
        }
    }
    verify_spsc_invariants(producer, consumer, model);
}

fn run_spsc_ops(capacity: usize, slot_size: usize, use_peer: bool, ops: Vec<RingOp>) {
    let producer = SpscRing::create(capacity, slot_size).expect("create spsc ring");
    let peer = if use_peer {
        let (name, cap, size) = producer.descriptor();
        Some(SpscRing::open(name, cap, size).expect("open spsc peer"))
    } else {
        None
    };
    let consumer = peer.as_ref().unwrap_or(&producer);
    let mut model = QueueRefModel::new(capacity);
    verify_spsc_invariants(&producer, consumer, &model);

    for op in ops {
        step_spsc_op(&producer, consumer, &mut model, op, slot_size);
    }

    let mut drain_buf = vec![SENTINEL_BYTE; slot_size + 16];
    while let Some(expected) = model.queue.pop_front() {
        let got = unsafe { consumer.try_get_into_ptr(drain_buf.as_mut_ptr(), slot_size) };
        assert_eq!(got, TryGetInto::Loaded(expected.len()));
        assert_eq!(&drain_buf[..expected.len()], expected.as_slice());
        assert_all_sentinel(&drain_buf[expected.len()..]);
        drain_buf[..expected.len()].fill(SENTINEL_BYTE);
        verify_spsc_invariants(&producer, consumer, &model);
    }
    let final_state = unsafe { consumer.try_get_into_ptr(drain_buf.as_mut_ptr(), slot_size) };
    let expected_empty = if model.closed {
        TryGetInto::Closed
    } else {
        TryGetInto::Empty
    };
    assert_eq!(final_state, expected_empty);
    if !model.closed {
        producer.close();
        model.closed = true;
        verify_spsc_invariants(&producer, consumer, &model);
        let closed_state = unsafe { consumer.try_get_into_ptr(drain_buf.as_mut_ptr(), slot_size) };
        assert_eq!(closed_state, TryGetInto::Closed);
    }
}

fn verify_fixed_spsc_invariants(
    producer: &FixedSpscRing,
    consumer: &FixedSpscRing,
    model: &QueueRefModel,
) {
    assert_eq!(producer.qsize(), model.len());
    assert_eq!(consumer.qsize(), model.len());
    assert_eq!(producer.is_closed(), model.closed);
    assert_eq!(consumer.is_closed(), model.closed);
}

fn step_fixed_spsc_op(
    producer: &FixedSpscRing,
    consumer: &FixedSpscRing,
    model: &mut QueueRefModel,
    op: RingOp,
    record_size: usize,
) {
    match op {
        RingOp::Put(spec) => {
            let payload = spec.materialize_exact(record_size);
            let got = unsafe { producer.try_put_from_ptr(payload.as_ptr()) };
            assert_eq!(got, model.expected_put(payload));
        }
        RingOp::Get => {
            let mut out = vec![SENTINEL_BYTE; record_size + 16];
            let got = unsafe { consumer.try_get_into_ptr(out.as_mut_ptr()) };
            match model.queue.pop_front() {
                None => {
                    let expected = if model.closed {
                        TryGetFixedInto::Closed
                    } else {
                        TryGetFixedInto::Empty
                    };
                    assert_eq!(got, expected);
                    assert_all_sentinel(&out);
                }
                Some(expected) => {
                    assert_eq!(got, TryGetFixedInto::Loaded(record_size));
                    assert_eq!(&out[..record_size], expected.as_slice());
                    assert_all_sentinel(&out[record_size..]);
                }
            }
        }
        RingOp::PutBatchSlices(specs) => {
            let items: Vec<Vec<u8>> = specs
                .iter()
                .map(|s| s.materialize_exact(record_size))
                .collect();
            let slices = build_slice_descriptors(&items);
            let got = unsafe { producer.try_put_many_from_slices(&slices) };
            assert_eq!(got, model.expected_put_many(&items));
        }
        RingOp::PutBatchPtr { item, count } => {
            let payload = item.materialize_exact(record_size);
            let count = count.min(model.capacity * 2);
            let flat = pack_uniform_buffer(&payload, count);
            let ptr = if count == 0 {
                NonNull::<u8>::dangling().as_ptr()
            } else {
                flat.as_ptr()
            };
            let got = unsafe { producer.try_put_batch_from_ptr(ptr, count) };
            assert_eq!(got, model.expected_put_repeated(&payload, count));
        }
        RingOp::PutRepeated { item, count } => {
            let payload = item.materialize_exact(record_size);
            let count = count.min(model.capacity * 2);
            let got = unsafe { producer.try_put_many_repeated_from_ptr(payload.as_ptr(), count) };
            assert_eq!(got, model.expected_put_repeated(&payload, count));
        }
        RingOp::GetBatch {
            max_count,
            use_claim,
        } => {
            let max_count = max_count.min(model.capacity * 2);
            if use_claim {
                match consumer.try_claim_get_many(max_count) {
                    FixedSpscTryGetManyClaim::Loaded(claim) => {
                        let expected_n = if max_count == 0 {
                            0
                        } else {
                            assert!(!model.queue.is_empty());
                            max_count.min(model.queue.len())
                        };
                        assert_eq!(claim.len(), expected_n);
                        for i in 0..expected_n {
                            let expected = model.queue.pop_front().unwrap();
                            assert_eq!(claim.as_slice(i), expected.as_slice());
                        }
                    }
                    FixedSpscTryGetManyClaim::Empty => {
                        assert!(max_count > 0 && model.queue.is_empty() && !model.closed);
                    }
                    FixedSpscTryGetManyClaim::Closed => {
                        assert!(max_count > 0 && model.queue.is_empty() && model.closed);
                    }
                }
            } else {
                check_fixed_get_batch_result(
                    |dst, len_ptr| {
                        unsafe { consumer.try_get_batch_into_ptr(dst, len_ptr, max_count) }.into()
                    },
                    &mut model.queue,
                    model.closed,
                    record_size,
                    max_count,
                    LengthsOutMode::Aligned,
                );
            }
        }
        RingOp::GetBatchCheckedStride {
            max_count,
            lengths_mode,
            ..
        } => {
            let max_count = max_count.min(model.capacity * 2);
            check_fixed_get_batch_result(
                |dst, len_ptr| {
                    unsafe { consumer.try_get_batch_into_ptr(dst, len_ptr, max_count) }.into()
                },
                &mut model.queue,
                model.closed,
                record_size,
                max_count,
                lengths_mode,
            );
        }
        RingOp::ClaimPutCommit(spec) => {
            let payload = spec.materialize_exact(record_size);
            match producer.try_claim_put() {
                FixedSpscTryPutClaim::Claimed(mut slot) => {
                    assert!(!model.closed && model.queue.len() < model.capacity);
                    assert_eq!(slot.as_mut_slice().len(), record_size);
                    slot.as_mut_slice().copy_from_slice(&payload);
                    slot.publish();
                    model.queue.push_back(payload);
                }
                FixedSpscTryPutClaim::Full => {
                    assert!(!model.closed && model.queue.len() == model.capacity);
                }
                FixedSpscTryPutClaim::Closed => {
                    assert!(model.closed);
                }
            }
        }
        RingOp::ClaimPutCancel(spec) => {
            let scribble = spec.materialize_exact(record_size);
            match producer.try_claim_put() {
                FixedSpscTryPutClaim::Claimed(mut slot) => {
                    assert!(!model.closed && model.queue.len() < model.capacity);
                    slot.as_mut_slice().copy_from_slice(&scribble);
                    // Intentionally leave unpublished so claim cancels on scope exit.
                }
                FixedSpscTryPutClaim::Full => {
                    assert!(!model.closed && model.queue.len() == model.capacity);
                }
                FixedSpscTryPutClaim::Closed => {
                    assert!(model.closed);
                }
            }
        }
        RingOp::ClaimGetCommit => match consumer.try_claim_get() {
            FixedSpscTryGetClaim::Loaded(mut rec) => {
                let expected = model.queue.pop_front().expect("queue empty on Loaded");
                assert_eq!(rec.as_slice(), expected.as_slice());
                rec.release();
            }
            FixedSpscTryGetClaim::Empty => {
                assert!(model.queue.is_empty() && !model.closed);
            }
            FixedSpscTryGetClaim::Closed => {
                assert!(model.queue.is_empty() && model.closed);
            }
        },
        RingOp::ClaimGetCancel => match consumer.try_claim_get_raw() {
            Ok((_pos, ptr_addr, len)) => {
                assert_eq!(len, record_size);
                let expected = model.queue.front().expect("queue empty on raw get claim");
                let actual = unsafe { std::slice::from_raw_parts(ptr_addr as *const u8, len) };
                assert_eq!(actual, expected.as_slice());
            }
            Err(TryGetFixedInto::Empty) => assert!(model.queue.is_empty() && !model.closed),
            Err(TryGetFixedInto::Closed) => assert!(model.queue.is_empty() && model.closed),
            Err(TryGetFixedInto::Loaded(_)) => panic!("unexpected Loaded error"),
        },
        RingOp::Close { close_via_peer } => {
            if close_via_peer {
                consumer.close();
            } else {
                producer.close();
            }
            model.closed = true;
        }
    }
    verify_fixed_spsc_invariants(producer, consumer, model);
}

fn run_fixed_spsc_ops(capacity: usize, record_size: usize, use_peer: bool, ops: Vec<RingOp>) {
    let producer = FixedSpscRing::create(capacity, record_size).expect("create fixed spsc ring");
    let peer = if use_peer {
        let (name, cap, size) = producer.descriptor();
        Some(FixedSpscRing::open(name, cap, size).expect("open fixed spsc peer"))
    } else {
        None
    };
    let consumer = peer.as_ref().unwrap_or(&producer);
    let mut model = QueueRefModel::new(capacity);
    verify_fixed_spsc_invariants(&producer, consumer, &model);

    for op in ops {
        step_fixed_spsc_op(&producer, consumer, &mut model, op, record_size);
    }

    let mut drain_buf = vec![SENTINEL_BYTE; record_size + 16];
    while let Some(expected) = model.queue.pop_front() {
        let got = unsafe { consumer.try_get_into_ptr(drain_buf.as_mut_ptr()) };
        assert_eq!(got, TryGetFixedInto::Loaded(record_size));
        assert_eq!(&drain_buf[..record_size], expected.as_slice());
        assert_all_sentinel(&drain_buf[record_size..]);
        drain_buf[..record_size].fill(SENTINEL_BYTE);
        verify_fixed_spsc_invariants(&producer, consumer, &model);
    }
    let final_state = unsafe { consumer.try_get_into_ptr(drain_buf.as_mut_ptr()) };
    let expected_empty = if model.closed {
        TryGetFixedInto::Closed
    } else {
        TryGetFixedInto::Empty
    };
    assert_eq!(final_state, expected_empty);
    if !model.closed {
        producer.close();
        model.closed = true;
        verify_fixed_spsc_invariants(&producer, consumer, &model);
        let closed_state = unsafe { consumer.try_get_into_ptr(drain_buf.as_mut_ptr()) };
        assert_eq!(closed_state, TryGetFixedInto::Closed);
    }
}

fn check_mpmc_fixed_get_batch(
    consumer: &SharedRing,
    model: &mut MpmcRefModel,
    max_count: usize,
    lengths_mode: LengthsOutMode,
) {
    let before_len = model.queue.len();
    let slot_size = model.slot_size;
    check_fixed_get_batch_result(
        |dst, len_ptr| unsafe {
            consumer
                .try_get_batch_into_ptr(dst, slot_size, len_ptr, false, true, max_count)
                .into()
        },
        &mut model.queue,
        model.closed,
        slot_size,
        max_count,
        lengths_mode,
    );
    let consumed = before_len - model.queue.len();
    model.deq_pos += consumed as u64;
}

fn check_mpmc_var_get_batch(
    consumer: &SharedRing,
    model: &mut MpmcRefModel,
    max_count: usize,
    target_stride: usize,
    check_stride: bool,
    lengths_mode: LengthsOutMode,
) {
    let slot_size = model.slot_size;
    let before_len = model.queue.len();
    check_variable_get_batch_result(
        |dst, len_ptr| unsafe {
            consumer.try_get_batch_into_ptr(
                dst,
                target_stride,
                len_ptr,
                check_stride,
                false,
                max_count,
            )
        },
        &mut model.queue,
        VarBatchCheckSpec {
            closed: model.closed,
            max_count,
            target_stride,
            check_stride,
            slot_size,
            lengths_mode,
        },
    );
    let consumed = before_len - model.queue.len();
    model.deq_pos += consumed as u64;
}

fn step_mpmc_base_op(
    producer: &SharedRing,
    peer: &SharedRing,
    model: &mut MpmcRefModel,
    op: RingOp,
) {
    let slot_size = model.slot_size;
    let write_len_meta = !model.fixed_records;
    match op {
        RingOp::Put(spec) => {
            if model.fixed_records {
                let payload = spec.materialize_exact(slot_size);
                let got = unsafe { producer.try_put_fixed_from_ptr(payload.as_ptr()) };
                assert_eq!(got, model.expected_put(payload));
            } else {
                let payload = spec.materialize(slot_size);
                let got = unsafe { producer.try_put_from_ptr(payload.as_ptr(), payload.len()) };
                assert_eq!(got, model.expected_put(payload));
            }
        }
        RingOp::Get => {
            let mut out = vec![SENTINEL_BYTE; slot_size + 16];
            let got =
                unsafe { peer.try_get_into_ptr(out.as_mut_ptr(), slot_size, model.fixed_records) };
            match model.pop_one() {
                None => {
                    let expected = if model.closed {
                        TryGetInto::Closed
                    } else {
                        TryGetInto::Empty
                    };
                    assert_eq!(got, expected);
                    assert_all_sentinel(&out);
                }
                Some(expected) => {
                    assert_eq!(got, TryGetInto::Loaded(expected.len()));
                    assert_eq!(&out[..expected.len()], expected.as_slice());
                    assert_all_sentinel(&out[expected.len()..]);
                }
            }
        }
        RingOp::PutBatchSlices(specs) => {
            let items: Vec<Vec<u8>> = if model.fixed_records {
                specs
                    .iter()
                    .map(|s| s.materialize_exact(slot_size))
                    .collect()
            } else {
                specs.iter().map(|s| s.materialize(slot_size)).collect()
            };
            let slices = build_slice_descriptors(&items);
            let got = unsafe { producer.try_put_many_from_slices(&slices, write_len_meta) };
            assert_eq!(got, model.expected_put_many(&items));
        }
        RingOp::PutBatchPtr { item, count } => {
            let payload = if model.fixed_records {
                item.materialize_exact(slot_size)
            } else {
                item.materialize(slot_size)
            };
            let count = count.min(model.capacity * 2);
            let flat = pack_uniform_buffer(&payload, count);
            let ptr = source_ptr_for_uniform(&flat, payload.len(), count);
            let got = unsafe {
                producer.try_put_batch_from_ptr(ptr, payload.len(), count, write_len_meta)
            };
            assert_eq!(got, model.expected_put_repeated(&payload, count));
        }
        RingOp::PutRepeated { item, count } => {
            let payload = if model.fixed_records {
                item.materialize_exact(slot_size)
            } else {
                item.materialize(slot_size)
            };
            let count = count.min(model.capacity * 2);
            let got = unsafe {
                producer.try_put_many_repeated_from_ptr(
                    payload.as_ptr(),
                    payload.len(),
                    count,
                    write_len_meta,
                )
            };
            assert_eq!(got, model.expected_put_repeated(&payload, count));
        }
        RingOp::GetBatch {
            max_count,
            use_claim,
        } => {
            let max_count = max_count.min(model.capacity * 2);
            if use_claim {
                match peer.try_get_many_claim(max_count, model.fixed_records) {
                    TryGetManyClaim::Loaded(claim) => {
                        let expected_n = if max_count == 0 {
                            0
                        } else {
                            assert!(!model.queue.is_empty());
                            max_count.min(model.queue.len())
                        };
                        assert_eq!(claim.len(), expected_n);
                        for i in 0..expected_n {
                            let expected = model.pop_one().unwrap();
                            assert_eq!(claim.as_slice(i), expected.as_slice());
                        }
                    }
                    TryGetManyClaim::Empty => {
                        assert!(max_count > 0 && model.queue.is_empty() && !model.closed);
                    }
                    TryGetManyClaim::Closed => {
                        assert!(max_count > 0 && model.queue.is_empty() && model.closed);
                    }
                }
            } else if model.fixed_records {
                check_mpmc_fixed_get_batch(peer, model, max_count, LengthsOutMode::Aligned);
            } else {
                check_mpmc_var_get_batch(
                    peer,
                    model,
                    max_count,
                    slot_size,
                    true,
                    LengthsOutMode::Aligned,
                );
            }
        }
        RingOp::GetBatchCheckedStride {
            max_count,
            target_stride,
            check_stride,
            lengths_mode,
        } => {
            let max_count = max_count.min(model.capacity * 2);
            if model.fixed_records {
                check_mpmc_fixed_get_batch(peer, model, max_count, lengths_mode);
            } else {
                let target_stride = target_stride % (slot_size + 1);
                check_mpmc_var_get_batch(
                    peer,
                    model,
                    max_count,
                    target_stride,
                    check_stride,
                    lengths_mode,
                );
            }
        }
        RingOp::ClaimPutCommit(spec) => {
            if model.fixed_records {
                let payload = spec.materialize_exact(slot_size);
                let got = unsafe { producer.try_put_fixed_from_ptr(payload.as_ptr()) };
                assert_eq!(got, model.expected_put(payload));
            } else {
                let payload = spec.materialize(slot_size);
                let got = unsafe { producer.try_put_from_ptr(payload.as_ptr(), payload.len()) };
                assert_eq!(got, model.expected_put(payload));
            }
        }
        RingOp::ClaimPutCancel(_) => {
            // MPMC has no producer write claim; exercise empty slice no-op put invariant.
            let got = unsafe { producer.try_put_many_from_slices(&[], write_len_meta) };
            let expected = if model.closed {
                TryPutMany::Closed
            } else {
                TryPutMany::Stored(0)
            };
            assert_eq!(got, expected);
        }
        RingOp::ClaimGetCommit => match peer.try_claim_get(model.fixed_records) {
            TryGetClaim::Loaded(mut msg) => {
                let expected = model.pop_one().expect("queue empty on Loaded claim");
                assert_eq!(msg.as_slice(), expected.as_slice());
                msg.release();
            }
            TryGetClaim::Empty => assert!(model.queue.is_empty() && !model.closed),
            TryGetClaim::Closed => assert!(model.queue.is_empty() && model.closed),
        },
        RingOp::ClaimGetCancel => {
            if let Some(head) = model.queue.front() {
                if !head.is_empty() {
                    let mut probe = vec![SENTINEL_BYTE; head.len() + 4];
                    let got = unsafe {
                        peer.try_get_into_ptr(
                            probe.as_mut_ptr(),
                            head.len() - 1,
                            model.fixed_records,
                        )
                    };
                    assert_eq!(got, TryGetInto::PayloadTooLarge(head.len()));
                    assert_all_sentinel(&probe);
                    return;
                }
            }
            let got = unsafe {
                peer.try_get_batch_into_ptr(
                    NonNull::<u8>::dangling().as_ptr(),
                    slot_size,
                    None,
                    false,
                    model.fixed_records,
                    0,
                )
            };
            assert_eq!(got, TryGetMany::Loaded(0));
        }
        RingOp::Close { close_via_peer } => {
            if close_via_peer {
                peer.close();
            } else {
                producer.close();
            }
            model.closed = true;
        }
    }
}

fn release_pinned_claim_at(
    held: &mut Vec<(u64, Vec<u8>, ClaimedMessage<'_>)>,
    model: &mut MpmcRefModel,
    idx: usize,
) {
    let (pos, expected, mut claim) = held.swap_remove(idx);
    assert_eq!(claim.as_slice(), expected.as_slice());
    claim.release();
    let removed = model.pinned.remove(&pos);
    assert_eq!(removed.as_ref(), Some(&expected));
}

fn step_mpmc_op<'a>(
    producer: &'a SharedRing,
    peer: &'a SharedRing,
    model: &mut MpmcRefModel,
    held: &mut Vec<(u64, Vec<u8>, ClaimedMessage<'a>)>,
    op: MpmcOp,
) {
    match op {
        MpmcOp::Ring(ring_op) => {
            step_mpmc_base_op(producer, peer, model, ring_op);
        }
        MpmcOp::HoldClaimGet => match peer.try_claim_get(model.fixed_records) {
            TryGetClaim::Loaded(claim) => {
                let claimed_pos = model.deq_pos;
                let expected = model.pop_one().expect("queue empty on held claim");
                assert_eq!(claim.as_slice(), expected.as_slice());
                model.pinned.insert(claimed_pos, expected.clone());
                held.push((claimed_pos, expected, claim));
            }
            TryGetClaim::Empty => assert!(model.queue.is_empty() && !model.closed),
            TryGetClaim::Closed => assert!(model.queue.is_empty() && model.closed),
        },
        MpmcOp::ReleasePinnedClaim(hint) => {
            if !held.is_empty() {
                let idx = hint % held.len();
                release_pinned_claim_at(held, model, idx);
            }
        }
        MpmcOp::GetSmallProbe(probe_len) => {
            let max_len = probe_len % (model.slot_size + 1);
            let mut buf = vec![SENTINEL_BYTE; max_len.max(1) + 16];
            let got =
                unsafe { peer.try_get_into_ptr(buf.as_mut_ptr(), max_len, model.fixed_records) };
            match model.queue.front() {
                None => {
                    let expected = if model.closed {
                        TryGetInto::Closed
                    } else {
                        TryGetInto::Empty
                    };
                    assert_eq!(got, expected);
                    assert_all_sentinel(&buf);
                }
                Some(head) if head.len() > max_len => {
                    assert_eq!(got, TryGetInto::PayloadTooLarge(head.len()));
                    assert_all_sentinel(&buf);
                }
                Some(_) => {
                    let expected = model.pop_one().unwrap();
                    assert_eq!(got, TryGetInto::Loaded(expected.len()));
                    assert_eq!(&buf[..expected.len()], expected.as_slice());
                    assert_all_sentinel(&buf[expected.len()..]);
                }
            }
        }
    }
    model.check_invariants(producer, peer);
}

fn execute_mpmc_trace(
    producer: &SharedRing,
    peer: &SharedRing,
    fixed_records: bool,
    ops: Vec<MpmcOp>,
) {
    let capacity = producer.capacity();
    let slot_size = producer.slot_size();
    let mut model = MpmcRefModel::new(capacity, slot_size, fixed_records);
    model.check_invariants(producer, peer);
    let mut held: Vec<(u64, Vec<u8>, ClaimedMessage<'_>)> = Vec::new();

    for op in ops {
        step_mpmc_op(producer, peer, &mut model, &mut held, op);
    }

    while !held.is_empty() {
        let last = held.len() - 1;
        release_pinned_claim_at(&mut held, &mut model, last);
        model.check_invariants(producer, peer);
    }

    let mut drain_buf = vec![SENTINEL_BYTE; slot_size + 16];
    while let Some(expected) = model.pop_one() {
        let got = unsafe {
            peer.try_get_into_ptr(drain_buf.as_mut_ptr(), slot_size, model.fixed_records)
        };
        assert_eq!(got, TryGetInto::Loaded(expected.len()));
        assert_eq!(&drain_buf[..expected.len()], expected.as_slice());
        assert_all_sentinel(&drain_buf[expected.len()..]);
        drain_buf[..expected.len()].fill(SENTINEL_BYTE);
        model.check_invariants(producer, peer);
    }
    let final_state =
        unsafe { peer.try_get_into_ptr(drain_buf.as_mut_ptr(), slot_size, model.fixed_records) };
    let expected_empty = if model.closed {
        TryGetInto::Closed
    } else {
        TryGetInto::Empty
    };
    assert_eq!(final_state, expected_empty);
    if !model.closed {
        producer.close();
        model.closed = true;
        model.check_invariants(producer, peer);
        let closed_state = unsafe {
            peer.try_get_into_ptr(drain_buf.as_mut_ptr(), slot_size, model.fixed_records)
        };
        assert_eq!(closed_state, TryGetInto::Closed);
    }
}

fn run_mpmc_ops(
    capacity: usize,
    slot_size: usize,
    fixed_records: bool,
    use_peer: bool,
    ops: Vec<MpmcOp>,
) {
    let producer = if fixed_records {
        SharedRing::create_fixed(capacity, slot_size).expect("create fixed mpmc ring")
    } else {
        SharedRing::create(capacity, slot_size).expect("create variable mpmc ring")
    };
    let peer = if use_peer {
        let (name, cap, size) = producer.descriptor();
        Some(if fixed_records {
            SharedRing::open_fixed(name, cap, size).expect("open fixed mpmc peer")
        } else {
            SharedRing::open(name, cap, size).expect("open variable mpmc peer")
        })
    } else {
        None
    };
    let peer_ref = peer.as_ref().unwrap_or(&producer);
    execute_mpmc_trace(&producer, peer_ref, fixed_records, ops);
}

#[test]
fn miri_deterministic_differential_smoke_spsc_and_fixed() {
    let spsc_ops = vec![
        RingOp::Put(PayloadSpec::Literal(Vec::new())),
        RingOp::Get,
        RingOp::Put(PayloadSpec::Pattern { len: 4, seed: 99 }),
        RingOp::GetBatchCheckedStride {
            max_count: 1,
            target_stride: 4,
            check_stride: false,
            lengths_mode: LengthsOutMode::None,
        },
        RingOp::ClaimPutCancel(PayloadSpec::Literal(vec![0xDE, 0xAD])),
        RingOp::ClaimPutCommit(PayloadSpec::Literal(b"hi".to_vec())),
        RingOp::ClaimGetCancel,
        RingOp::ClaimGetCommit,
        RingOp::PutBatchSlices(vec![
            PayloadSpec::Literal(vec![]),
            PayloadSpec::Literal(b"abc".to_vec()),
        ]),
        RingOp::GetBatchCheckedStride {
            max_count: 3,
            target_stride: 2,
            check_stride: true,
            lengths_mode: LengthsOutMode::Unaligned,
        },
        RingOp::PutBatchPtr {
            item: PayloadSpec::Literal(b"123".to_vec()),
            count: 2,
        },
        RingOp::PutRepeated {
            item: PayloadSpec::Literal(b"zz".to_vec()),
            count: 2,
        },
        RingOp::GetBatch {
            max_count: 2,
            use_claim: true,
        },
        RingOp::GetBatch {
            max_count: 2,
            use_claim: false,
        },
        RingOp::Close {
            close_via_peer: true,
        },
    ];
    run_spsc_ops(1, 5, true, spsc_ops.clone());
    run_spsc_ops(3, 5, false, spsc_ops);

    let fixed_ops = vec![
        RingOp::Put(PayloadSpec::Pattern { len: 11, seed: 1 }),
        RingOp::ClaimGetCancel,
        RingOp::Get,
        RingOp::ClaimPutCancel(PayloadSpec::Pattern { len: 11, seed: 2 }),
        RingOp::ClaimPutCommit(PayloadSpec::Pattern { len: 11, seed: 3 }),
        RingOp::ClaimGetCommit,
        RingOp::PutBatchSlices(vec![
            PayloadSpec::Pattern { len: 11, seed: 4 },
            PayloadSpec::Pattern { len: 11, seed: 5 },
        ]),
        RingOp::GetBatchCheckedStride {
            max_count: 2,
            target_stride: 0,
            check_stride: false,
            lengths_mode: LengthsOutMode::Unaligned,
        },
        RingOp::PutBatchPtr {
            item: PayloadSpec::Pattern { len: 11, seed: 6 },
            count: 2,
        },
        RingOp::PutRepeated {
            item: PayloadSpec::Pattern { len: 11, seed: 7 },
            count: 2,
        },
        RingOp::GetBatch {
            max_count: 2,
            use_claim: true,
        },
        RingOp::GetBatchCheckedStride {
            max_count: 2,
            target_stride: 0,
            check_stride: false,
            lengths_mode: LengthsOutMode::None,
        },
        RingOp::Close {
            close_via_peer: false,
        },
    ];
    run_fixed_spsc_ops(1, 11, true, fixed_ops.clone());
    run_fixed_spsc_ops(3, 1, false, fixed_ops);
}

#[test]
fn miri_deterministic_differential_smoke_mpmc() {
    let mpmc_ops = vec![
        MpmcOp::Ring(RingOp::Put(PayloadSpec::Literal(Vec::new()))),
        MpmcOp::Ring(RingOp::Put(PayloadSpec::Literal(b"hello".to_vec()))),
        MpmcOp::HoldClaimGet,
        MpmcOp::HoldClaimGet,
        MpmcOp::Ring(RingOp::Put(PayloadSpec::Literal(b"wrap".to_vec()))),
        MpmcOp::ReleasePinnedClaim(0),
        MpmcOp::Ring(RingOp::PutBatchSlices(vec![
            PayloadSpec::Literal(b"a".to_vec()),
            PayloadSpec::Literal(b"bbbb".to_vec()),
        ])),
        MpmcOp::GetSmallProbe(2),
        MpmcOp::Ring(RingOp::ClaimGetCancel),
        MpmcOp::Ring(RingOp::GetBatchCheckedStride {
            max_count: 3,
            target_stride: 2,
            check_stride: true,
            lengths_mode: LengthsOutMode::Unaligned,
        }),
        MpmcOp::ReleasePinnedClaim(0),
        MpmcOp::Ring(RingOp::ClaimPutCancel(PayloadSpec::Literal(vec![1]))),
        MpmcOp::Ring(RingOp::ClaimPutCommit(PayloadSpec::Literal(b"c".to_vec()))),
        MpmcOp::Ring(RingOp::ClaimGetCommit),
        MpmcOp::Ring(RingOp::PutRepeated {
            item: PayloadSpec::Literal(b"rr".to_vec()),
            count: 2,
        }),
        MpmcOp::Ring(RingOp::GetBatch {
            max_count: 4,
            use_claim: true,
        }),
        MpmcOp::Ring(RingOp::GetBatchCheckedStride {
            max_count: 2,
            target_stride: 7,
            check_stride: false,
            lengths_mode: LengthsOutMode::None,
        }),
        MpmcOp::Ring(RingOp::Close {
            close_via_peer: false,
        }),
    ];
    run_mpmc_ops(2, 7, false, true, mpmc_ops.clone());
    run_mpmc_ops(3, 9, true, true, mpmc_ops);
}

#[cfg(not(miri))]
mod prop_suites {
    use super::*;
    use proptest::prelude::*;

    fn mirrored_cap() -> usize {
        (os_page_size() / 512).max(4)
    }

    fn lengths_mode_strategy() -> impl Strategy<Value = LengthsOutMode> {
        prop_oneof![
            Just(LengthsOutMode::Aligned),
            Just(LengthsOutMode::Unaligned),
            Just(LengthsOutMode::None),
        ]
    }

    fn small_payload_strategy(max_len: usize) -> impl Strategy<Value = PayloadSpec> {
        prop::collection::vec(any::<u8>(), 0..=max_len).prop_map(PayloadSpec::Literal)
    }

    fn exact_payload_strategy(exact_len: usize) -> impl Strategy<Value = PayloadSpec> {
        prop::collection::vec(any::<u8>(), exact_len..=exact_len).prop_map(PayloadSpec::Literal)
    }

    fn bounded_pattern_strategy(max_len: usize) -> impl Strategy<Value = PayloadSpec> {
        let len_strat = if max_len >= OVERSIZE_MIN_BYTES {
            prop_oneof![
                Just(0usize),
                Just(1usize),
                Just(INLINE_LIMIT_BYTES - 1),
                Just(INLINE_LIMIT_BYTES),
                Just(OVERSIZE_MIN_BYTES),
                Just(max_len),
                0..=max_len,
            ]
            .boxed()
        } else {
            prop_oneof![
                Just(0usize),
                Just(1usize),
                Just(4096usize.min(max_len)),
                Just((max_len / 2).max(1)),
                Just(max_len.saturating_sub(1)),
                Just(max_len),
                0..=max_len,
            ]
            .boxed()
        };
        (len_strat, any::<u64>()).prop_map(|(len, seed)| PayloadSpec::Pattern { len, seed })
    }

    fn base_ring_op_strategy(
        max_len: usize,
        max_batch: usize,
        allow_variable_lengths: bool,
        use_patterns: bool,
        claim_put_commit_weight: u32,
    ) -> BoxedStrategy<RingOp> {
        let payload_strat = if !allow_variable_lengths && !use_patterns {
            exact_payload_strategy(max_len).boxed()
        } else if use_patterns {
            bounded_pattern_strategy(max_len).boxed()
        } else {
            small_payload_strategy(max_len).boxed()
        };

        let batch_items = prop::collection::vec(payload_strat.clone(), 0..=max_batch);
        prop_oneof![
            3 => payload_strat.clone().prop_map(RingOp::Put),
            3 => Just(RingOp::Get),
            2 => batch_items.prop_map(RingOp::PutBatchSlices),
            2 => (payload_strat.clone(), 0..=max_batch)
                .prop_map(|(item, count)| RingOp::PutBatchPtr { item, count }),
            1 => (payload_strat.clone(), 0..=max_batch)
                .prop_map(|(item, count)| RingOp::PutRepeated { item, count }),
            2 => (0..=max_batch, any::<bool>())
                .prop_map(|(max_count, use_claim)| RingOp::GetBatch { max_count, use_claim }),
            2 => (
                0..=max_batch,
                0..=max_len,
                any::<bool>(),
                lengths_mode_strategy(),
            )
                .prop_map(|(max_count, target_stride, check_stride, lengths_mode)| {
                    RingOp::GetBatchCheckedStride {
                        max_count,
                        target_stride,
                        check_stride,
                        lengths_mode,
                    }
                }),
            claim_put_commit_weight => payload_strat.clone().prop_map(RingOp::ClaimPutCommit),
            1 => payload_strat.prop_map(RingOp::ClaimPutCancel),
            2 => Just(RingOp::ClaimGetCommit),
            1 => Just(RingOp::ClaimGetCancel),
            1 => any::<bool>().prop_map(|close_via_peer| RingOp::Close { close_via_peer }),
        ]
        .boxed()
    }

    fn ring_ops_strategy(
        max_len: usize,
        max_batch: usize,
        max_ops: usize,
        allow_variable_lengths: bool,
        use_patterns: bool,
    ) -> impl Strategy<Value = Vec<RingOp>> {
        let op_strat =
            base_ring_op_strategy(max_len, max_batch, allow_variable_lengths, use_patterns, 2);
        prop::collection::vec(op_strat, 1..=max_ops)
    }

    fn mpmc_ops_strategy(
        max_len: usize,
        max_batch: usize,
        max_ops: usize,
        allow_variable_lengths: bool,
        use_patterns: bool,
    ) -> impl Strategy<Value = Vec<MpmcOp>> {
        let base_op =
            base_ring_op_strategy(max_len, max_batch, allow_variable_lengths, use_patterns, 1);
        let mpmc_op = prop_oneof![
            8 => base_op.prop_map(MpmcOp::Ring),
            2 => Just(MpmcOp::HoldClaimGet),
            2 => (0usize..32).prop_map(MpmcOp::ReleasePinnedClaim),
            1 => (0..=max_len).prop_map(MpmcOp::GetSmallProbe),
        ];
        prop::collection::vec(mpmc_op, 1..=max_ops)
    }

    fn mpmc_capacity_strategy() -> impl Strategy<Value = usize> {
        prop_oneof![
            Just(2),
            Just(3),
            Just(4),
            Just(5),
            Just(7),
            Just(8),
            Just(16),
            2..=17usize,
        ]
    }

    fn spsc_capacity_strategy() -> impl Strategy<Value = usize> {
        prop_oneof![
            Just(1),
            Just(2),
            Just(3),
            Just(4),
            Just(5),
            Just(8),
            Just(13),
            1..=17usize,
        ]
    }

    fn small_slot_size_strategy() -> impl Strategy<Value = usize> {
        prop_oneof![
            Just(1),
            Just(3),
            Just(7),
            Just(8),
            Just(9),
            Just(13),
            Just(17),
            Just(33),
            Just(65),
            1..=128usize,
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        #[test]
        fn mpmc_variable_matches_reference_model(
            (capacity, slot_size, use_peer, ops) in (
                mpmc_capacity_strategy(),
                small_slot_size_strategy(),
                any::<bool>(),
            ).prop_flat_map(|(cap, slot_size, use_peer)| {
                (
                    Just(cap),
                    Just(slot_size),
                    Just(use_peer),
                    mpmc_ops_strategy(slot_size, cap + 3, 64, true, false),
                )
            })
        ) {
            run_mpmc_ops(capacity, slot_size, false, use_peer, ops);
        }

        #[test]
        fn mpmc_fixed_matches_reference_model(
            (capacity, record_size, use_peer, ops) in (
                mpmc_capacity_strategy(),
                small_slot_size_strategy(),
                any::<bool>(),
            ).prop_flat_map(|(cap, record_size, use_peer)| {
                (
                    Just(cap),
                    Just(record_size),
                    Just(use_peer),
                    mpmc_ops_strategy(record_size, cap + 3, 64, false, false),
                )
            })
        ) {
            run_mpmc_ops(capacity, record_size, true, use_peer, ops);
        }

        #[test]
        fn spsc_variable_matches_reference_model(
            (capacity, slot_size, use_peer, ops) in (
                spsc_capacity_strategy(),
                small_slot_size_strategy(),
                any::<bool>(),
            ).prop_flat_map(|(cap, slot_size, use_peer)| {
                (
                    Just(cap),
                    Just(slot_size),
                    Just(use_peer),
                    ring_ops_strategy(slot_size, cap + 3, 64, true, false),
                )
            })
        ) {
            run_spsc_ops(capacity, slot_size, use_peer, ops);
        }

        #[test]
        fn fixed_spsc_matches_reference_model_across_arbitrary_lengths(
            (capacity, record_size, use_peer, ops) in (
                spsc_capacity_strategy(),
                small_slot_size_strategy(),
                any::<bool>(),
            ).prop_flat_map(|(cap, record_size, use_peer)| {
                (
                    Just(cap),
                    Just(record_size),
                    Just(use_peer),
                    ring_ops_strategy(record_size, cap + 3, 64, false, false),
                )
            })
        ) {
            run_fixed_spsc_ops(capacity, record_size, use_peer, ops);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 16, ..ProptestConfig::default() })]

        #[test]
        fn mirrored_page_wraparound_differential_all_rings(
            mpmc_ops in mpmc_ops_strategy(512, mirrored_cap() + 4, 48, true, true),
            spsc_ops in ring_ops_strategy(512, mirrored_cap() + 4, 48, true, true),
            fixed_ops in ring_ops_strategy(512, mirrored_cap() + 4, 48, false, true),
            use_peer in any::<bool>(),
        ) {
            let cap = mirrored_cap();
            run_mpmc_ops(cap, 512, false, use_peer, mpmc_ops);
            run_spsc_ops(cap, 512, use_peer, spsc_ops);
            run_fixed_spsc_ops(cap, 512, use_peer, fixed_ops);
        }

        #[test]
        fn inline_up_to_64kib_differential_all_rings(
            mpmc_cap in 2..=3usize,
            spsc_cap in 1..=3usize,
            use_peer in any::<bool>(),
            mpmc_ops in mpmc_ops_strategy(INLINE_LIMIT_BYTES, 4, 20, true, true),
            spsc_ops in ring_ops_strategy(INLINE_LIMIT_BYTES, 4, 20, true, true),
            fixed_ops in ring_ops_strategy(INLINE_LIMIT_BYTES, 4, 16, false, true),
        ) {
            run_mpmc_ops(mpmc_cap, INLINE_LIMIT_BYTES, false, use_peer, mpmc_ops);
            run_spsc_ops(spsc_cap, INLINE_LIMIT_BYTES, use_peer, spsc_ops);
            run_fixed_spsc_ops(spsc_cap, INLINE_LIMIT_BYTES, use_peer, fixed_ops);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 8, ..ProptestConfig::default() })]

        #[test]
        fn oversize_above_64kib_differential_all_rings(
            (slot_size, use_peer, mpmc_ops, spsc_ops, fixed_ops) in (
                OVERSIZE_MIN_BYTES..=OVERSIZE_MAX_BYTES,
                any::<bool>(),
            ).prop_flat_map(|(slot_size, use_peer)| {
                (
                    Just(slot_size),
                    Just(use_peer),
                    mpmc_ops_strategy(slot_size, 3, 14, true, true),
                    ring_ops_strategy(slot_size, 3, 14, true, true),
                    ring_ops_strategy(slot_size, 3, 12, false, true),
                )
            })
        ) {
            run_mpmc_ops(2, slot_size, false, use_peer, mpmc_ops);
            run_spsc_ops(1, slot_size, use_peer, spsc_ops);
            run_fixed_spsc_ops(2, slot_size, use_peer, fixed_ops);
        }
    }
}
